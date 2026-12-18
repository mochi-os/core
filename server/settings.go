// Mochi server: Settings
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"

	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

// Preference stores a user preference key-value pair
type Preference struct {
	Name  string
	Value string
}

// Setting stores a global setting key-value pair.
type Setting struct {
	Name  string
	Value string
}

// SystemSetting defines a system setting with validation and access control.
// Read access is decided by the classification alone - Public, UserReadable,
// neither (administrators), Secret (never returned). Writing is separate and
// needs the restricted settings/write permission.
type SystemSetting struct {
	Name         string // Setting name
	Pattern      string // Validation pattern for valid()
	Default      string // Default value
	Description  string // Human-readable description
	UserReadable bool   // Whether non-admin users can read this setting
	ReadOnly     bool   // Whether this setting can be modified by anyone
	Public       bool   // Whether this setting can be read without authentication
	Secret       bool   // Whether the value is a credential: never returned to a client (read paths report only whether it is set) and masked in the audit log
}

// system_settings defines all available system settings
var system_settings = map[string]SystemSetting{
	"apps_install_user": {
		Name:         "apps_install_user",
		Pattern:      "^(true|false)$",
		Default:      "true",
		Description:  "Whether non-administrators may install and upgrade apps",
		UserReadable: true,
		ReadOnly:     false,
		Public:       true,
	},
	"auth_email": {
		Name:         "auth_email",
		Pattern:      "^(required|allowed|disabled)$",
		Default:      "allowed",
		Description:  "Email-code login: required (every user must have it), allowed (opt-in), or disabled",
		UserReadable: true,
		ReadOnly:     false,
		Public:       true,
	},
	"auth_passkey": {
		Name:         "auth_passkey",
		Pattern:      "^(allowed|disabled)$",
		Default:      "allowed",
		Description:  "Passkey login: allowed (opt-in) or disabled. Cannot be required server-wide — not every user can register one.",
		UserReadable: true,
		ReadOnly:     false,
		Public:       true,
	},
	"auth_totp": {
		Name:         "auth_totp",
		Pattern:      "^(allowed|disabled)$",
		Default:      "allowed",
		Description:  "Authenticator app (TOTP) login: allowed (opt-in) or disabled. Cannot be required server-wide — not every user has one set up.",
		UserReadable: true,
		ReadOnly:     false,
		Public:       true,
	},
	"auth_recovery": {
		Name:         "auth_recovery",
		Pattern:      "^(allowed|disabled)$",
		Default:      "allowed",
		Description:  "Recovery code login: allowed (fallback) or disabled. Cannot be required — it's a break-glass method.",
		UserReadable: true,
		ReadOnly:     false,
		Public:       true,
	},
	"auth_oauth": {
		Name:         "auth_oauth",
		Pattern:      "^(allowed|disabled)$",
		Default:      "allowed",
		Description:  "Third-party (OAuth) login: allowed (opt-in) or disabled. Cannot be required server-wide — not every user links a provider.",
		UserReadable: true,
		ReadOnly:     false,
		Public:       true,
	},
	"default_theme": {
		Name:         "default_theme",
		Pattern:      "line",
		Default:      "12sE7AoAuAdWVsMxDPVY3PDM6YXhbwYfytGeDRD1TD49pKAuhno:blue",
		Description:  "Default theme for new users (entity:theme)",
		UserReadable: true,
		ReadOnly:     false,
	},
	"domains_verification": {
		Name:         "domains_verification",
		Pattern:      "^(true|false)$",
		Default:      "true",
		Description:  "Whether domains require verification before use",
		UserReadable: false,
		ReadOnly:     false,
	},
	"email_from": {
		Name:         "email_from",
		Pattern:      "email",
		Default:      "mochi-server@localhost",
		Description:  "Email address used as the sender for system emails",
		UserReadable: false,
		ReadOnly:     false,
	},
	"hostname_publish": {
		Name:         "hostname_publish",
		Pattern:      "^(true|false)$",
		Default:      "true",
		Description:  "Whether to announce this server's hostname to other servers",
		UserReadable: false,
		ReadOnly:     false,
	},
	"map_tile_url": {
		Name:         "map_tile_url",
		Pattern:      "line",
		Default:      "https://tile.openstreetmap.org/{z}/{x}/{y}.png",
		Description:  "Map tile URL template with {z}, {x} and {y} placeholders",
		UserReadable: true,
		ReadOnly:     false,
		Public:       true,
	},
	"map_tile_attribution": {
		Name:         "map_tile_attribution",
		Pattern:      "line",
		Default:      "© OpenStreetMap contributors",
		Description:  "Credit shown on every map for the tile source",
		UserReadable: true,
		ReadOnly:     false,
		Public:       true,
	},
	"hostname": {
		Name:         "hostname",
		Pattern:      "^[a-z0-9.-]{1,253}$",
		Default:      "",
		Description:  "Hostname announced to other servers (defaults to the operating system hostname)",
		UserReadable: false,
		ReadOnly:     false,
	},
	"relay": {
		Name:         "relay",
		Pattern:      "^(true|false)$",
		Default:      "true",
		Description:  "Act as a relay for other servers when this server is publicly reachable",
		UserReadable: false,
		ReadOnly:     false,
	},
	"login_app": {
		Name:         "login_app",
		Pattern:      "apppath",
		Default:      "login",
		Description:  "URL path of the app that provides the login experience (landing page and account interstitials)",
		UserReadable: false,
		ReadOnly:     false,
	},
	"handles": {
		Name:         "handles",
		Pattern:      "natural",
		Default:      "1",
		Description:  "How many handles each user may reserve for accounts on other networks; zero leaves them to administrators",
		UserReadable: true,
		ReadOnly:     false,
	},
	"fediverse": {
		Name:         "fediverse",
		Pattern:      "^(true|false)$",
		Default:      "true",
		Description:  "Whether this server hosts accounts on the fediverse (Mastodon, Lemmy and other ActivityPub servers)",
		UserReadable: true,
		ReadOnly:     false,
	},
	"bluesky": {
		Name:         "bluesky",
		Pattern:      "^(true|false)$",
		Default:      "true",
		Description:  "Whether this server hosts accounts on Bluesky",
		UserReadable: true,
		ReadOnly:     false,
	},
	"xmpp": {
		Name:         "xmpp",
		Pattern:      "^(true|false)$",
		Default:      "true",
		Description:  "Whether this server hosts accounts on XMPP",
		UserReadable: true,
		ReadOnly:     false,
	},
	"matrix": {
		Name:         "matrix",
		Pattern:      "^(true|false)$",
		Default:      "true",
		Description:  "Whether this server hosts accounts on Matrix",
		UserReadable: true,
		ReadOnly:     false,
	},
	"description": {
		Name:         "description",
		Pattern:      "line",
		Default:      "",
		Description:  "A short description of this server, published to the other networks it is on",
		UserReadable: true,
		ReadOnly:     false,
		Public:       true,
	},
	"labelers": {
		Name:         "labelers",
		Pattern:      "line",
		Default:      "",
		Description:  "Labellers on Bluesky whose labels apply to what this server's accounts read there, by identifier, comma separated, beside Bluesky's own",
		UserReadable: true,
		ReadOnly:     false,
	},
	"operator_name": {
		Name:         "operator_name",
		Pattern:      "line",
		Default:      "",
		Description:  "Operator name shown on the server (data controller for legal purposes)",
		UserReadable: true,
		ReadOnly:     false,
		Public:       true,
	},
	"operator_email": {
		Name:         "operator_email",
		Pattern:      "email",
		Default:      "",
		Description:  "Contact email for privacy and legal inquiries",
		UserReadable: true,
		ReadOnly:     false,
		Public:       true,
	},
	"operator_jurisdiction": {
		Name:         "operator_jurisdiction",
		Pattern:      "line",
		Default:      "",
		Description:  "Jurisdiction whose law applies to this server (e.g. 'England and Wales', 'California, USA')",
		UserReadable: true,
		ReadOnly:     false,
		Public:       true,
	},
	"server_started": {
		Name:         "server_started",
		Pattern:      "natural",
		Default:      "",
		Description:  "Server start timestamp",
		UserReadable: true,
		ReadOnly:     true,
	},
	"server_version": {
		Name:         "server_version",
		Pattern:      "line",
		Default:      build_version,
		Description:  "Server version",
		UserReadable: true,
		ReadOnly:     true,
	},
	"signup_enabled": {
		Name:         "signup_enabled",
		Pattern:      "^(true|false)$",
		Default:      "true",
		Description:  "Whether new user signup is enabled",
		UserReadable: false,
		ReadOnly:     false,
		Public:       true,
	},
	"oauth_public_url": {
		Name:         "oauth_public_url",
		Pattern:      "url",
		Default:      "",
		Description:  "Optional public base URL for OAuth redirects (e.g. https://mochi.example.com). Leave empty to derive from request host.",
		UserReadable: false,
		ReadOnly:     false,
	},
	"oauth_google_client_id": {
		Name:         "oauth_google_client_id",
		Pattern:      "line",
		Default:      "",
		Description:  "Google OAuth client ID (set both id and secret to enable Sign in with Google)",
		UserReadable: false,
		ReadOnly:     false,
	},
	"oauth_google_client_secret": {
		Secret:       true,
		Name:         "oauth_google_client_secret",
		Pattern:      "line",
		Default:      "",
		Description:  "Google OAuth client secret",
		UserReadable: false,
		ReadOnly:     false,
	},
	"oauth_github_client_id": {
		Name:         "oauth_github_client_id",
		Pattern:      "line",
		Default:      "",
		Description:  "GitHub OAuth client ID (set both id and secret to enable Sign in with GitHub)",
		UserReadable: false,
		ReadOnly:     false,
	},
	"oauth_github_client_secret": {
		Secret:       true,
		Name:         "oauth_github_client_secret",
		Pattern:      "line",
		Default:      "",
		Description:  "GitHub OAuth client secret",
		UserReadable: false,
		ReadOnly:     false,
	},
	"oauth_microsoft_client_id": {
		Name:         "oauth_microsoft_client_id",
		Pattern:      "line",
		Default:      "",
		Description:  "Microsoft OAuth client ID (set both id and secret to enable Sign in with Microsoft)",
		UserReadable: false,
		ReadOnly:     false,
	},
	"oauth_microsoft_client_secret": {
		Secret:       true,
		Name:         "oauth_microsoft_client_secret",
		Pattern:      "line",
		Default:      "",
		Description:  "Microsoft OAuth client secret",
		UserReadable: false,
		ReadOnly:     false,
	},
	"oauth_microsoft_tenant": {
		Name:         "oauth_microsoft_tenant",
		Pattern:      "^[A-Za-z0-9-]{1,64}$",
		Default:      "common",
		Description:  "Microsoft tenant: 'common' (any Microsoft account), 'organizations', 'consumers', or a specific tenant GUID",
		UserReadable: false,
		ReadOnly:     false,
	},
	"oauth_facebook_client_id": {
		Name:         "oauth_facebook_client_id",
		Pattern:      "line",
		Default:      "",
		Description:  "Facebook OAuth App ID (set both id and secret to enable Sign in with Facebook; requires Meta App Review for the email permission)",
		UserReadable: false,
		ReadOnly:     false,
	},
	"oauth_facebook_client_secret": {
		Secret:       true,
		Name:         "oauth_facebook_client_secret",
		Pattern:      "line",
		Default:      "",
		Description:  "Facebook OAuth App Secret",
		UserReadable: false,
		ReadOnly:     false,
	},
	"oauth_x_client_id": {
		Name:         "oauth_x_client_id",
		Pattern:      "line",
		Default:      "",
		Description:  "X OAuth client ID (set both id and secret to enable Sign in with X; the X app must have the users.email scope enabled)",
		UserReadable: false,
		ReadOnly:     false,
	},
	"oauth_x_client_secret": {
		Secret:       true,
		Name:         "oauth_x_client_secret",
		Pattern:      "line",
		Default:      "",
		Description:  "X OAuth client secret",
		UserReadable: false,
		ReadOnly:     false,
	},
	"fcm.firebase_config": {
		Name:         "fcm.firebase_config",
		Pattern:      "text",
		Default:      "",
		Description:  "google-services.json downloaded from Firebase Console (Project settings → General → Your apps). Public-by-design — exposed to the Android client by /notifications/-/push/setup. Setting this enables FCM as the primary push transport; leave empty to fall back to UnifiedPush.",
		UserReadable: true,
		Public:       true,
		ReadOnly:     false,
	},
	"fcm.service_account": {
		Secret:       true,
		Name:         "fcm.service_account",
		Pattern:      "text",
		Default:      "",
		Description:  "Firebase private key JSON downloaded from Firebase Console (Project settings → Service accounts → Generate new private key). Used by the Mochi server to send pushes via FCM HTTP v1. Secret — anyone with it can send pushes to any token registered against the same Firebase project.",
		UserReadable: false,
		ReadOnly:     false,
	},
}

var api_setting = sls.FromStringDict(sl.String("mochi.setting"), sl.StringDict{
	"get":  sl.NewBuiltin("mochi.setting.get", api_setting_get),
	"list": sl.NewBuiltin("mochi.setting.list", api_setting_list),
	"set":  sl.NewBuiltin("mochi.setting.set", api_setting_set),
})

// mochi.setting.get(name) -> string: Get a system setting value
func api_setting_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <name: string>")
	}

	name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid setting name")
	}

	def, exists := system_settings[name]
	if !exists {
		return sl_error(fn, "unknown setting %q", name)
	}

	// Public settings can be read without authentication
	if def.Public {
		value := setting_get(name, def.Default)
		return sl.String(value), nil
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	// Non-admins can only read user-readable settings
	if !user.administrator() && !def.UserReadable {
		return sl_error(fn, "access denied")
	}

	// Credentials are write-only; never hand the stored value to a caller.
	if def.Secret {
		return sl.String(""), nil
	}

	value := setting_get(name, def.Default)
	return sl.String(value), nil
}

// mochi.setting.set(name, value) -> bool: Set a system setting value (admin only)
func api_setting_set(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Check settings/write permission
	if err := require_permission(t, fn, "settings/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 2 {
		return sl_error(fn, "syntax: <name: string>, <value: string>")
	}

	name, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid setting name")
	}

	value, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid setting value")
	}

	def, exists := system_settings[name]
	if !exists {
		return sl_error(fn, "unknown setting %q", name)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	// Only administrators can modify settings
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	// Read-only settings cannot be modified. Both refusals are the
	// administrator's to act on, from a page that offers any value, so they
	// answer in the caller's language rather than as a server error.
	if def.ReadOnly {
		return sl_error(fn, "%v", refuse(http.StatusForbidden, "errors.setting_read_only", nil))
	}

	// Validate the value. The default is always accepted so clearable
	// settings (e.g. empty-default OAuth credentials) can be reset.
	if value != def.Default && !valid(value, def.Pattern) {
		return sl_error(fn, "%v", refuse(http.StatusBadRequest, "errors.setting_invalid", nil))
	}

	// Switching a sign-in method off drops it from every account's sign-in,
	// so it waits until every account has another way in; a read of the
	// accounts that fails lets nothing through.
	if method, ok := setting_methods[name]; ok && value == "disabled" {
		stranded, err := setting_method_stranded(method)
		if err != nil {
			warn("Setting %s: the accounts were not read: %v", name, err)
			return sl_error(fn, "%v", refuse(http.StatusInternalServerError, "errors.accounts_unreadable", nil))
		}
		if stranded && method == "email" {
			return sl_error(fn, "%v", refuse(http.StatusConflict, "errors.email_stranded", nil))
		}
		if stranded {
			return sl_error(fn, "%v", refuse(http.StatusConflict, "errors.method_stranded", nil))
		}
	}

	setting_set(name, value)
	// Announce hostname changes immediately rather than waiting for the
	// routine publish.
	if name == "hostname" || name == "hostname_publish" {
		peers_publish_request()
	}
	// Start or stop the relay service to match the new opt-out state.
	if name == "relay" {
		relay_service_update()
	}
	// Bluesky switched on: the relay is asked to listen before a first
	// account's events go out.
	if name == "bluesky" && value == "true" {
		atproto_crawls.Go(atproto_crawl_all)
	}
	// Never write a credential's value into the audit log.
	audit_value := value
	if def.Secret {
		audit_value = "***"
	}
	audit_settings_changed(user.Username, name, audit_value)
	return sl.True, nil
}

// mochi.setting.list() -> list: List all system settings (admin only)
func api_setting_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	// Only administrators can list all settings
	if !user.administrator() {
		return sl_error(fn, "not administrator")
	}

	var settings []map[string]any
	for _, def := range system_settings {
		value := setting_get(def.Name, def.Default)
		// Credentials are write-only: report only whether a value is set, never
		// the value itself, so it can't be read back through the admin UI.
		set := value != ""
		if def.Secret {
			value = ""
		}
		settings = append(settings, map[string]any{
			"name":          def.Name,
			"value":         value,
			"set":           set,
			"secret":        def.Secret,
			"default":       def.Default,
			"description":   def.Description,
			"pattern":       def.Pattern,
			"user_readable": def.UserReadable,
			"read_only":     def.ReadOnly,
			"public":        def.Public,
		})
	}

	return sl_encode(settings), nil
}

// setting_methods are the operator's switches of the sign-in methods, by
// setting, each naming its method in auth_factor_list.
var setting_methods = map[string]string{
	"auth_email":   "email",
	"auth_passkey": "passkey",
	"auth_totp":    "totp",
	"auth_oauth":   "oauth",
}

// setting_method_stranded reports whether some account would have no way to
// sign in with method switched off: no other factor that the operator allows,
// the user keeps on and the account holds (user_method_usable). A read of the
// users that fails is answered as its error, never as no one stranded.
func setting_method_stranded(method string) (bool, error) {
	db := db_open("db/users.db")
	rows, err := db.rows("select uid, disabled from users")
	if err != nil {
		return false, err
	}
	for _, row := range rows {
		user := &User{UID: row_string(row, "uid"), Disabled: row_string(row, "disabled")}
		usable := false
		for _, other := range auth_factor_list {
			if other != method && user_method_usable(user, other) {
				usable = true
				break
			}
		}
		if !usable {
			return true, nil
		}
	}
	return false, nil
}

// setting_signup_enabled returns whether new user signup is enabled
func setting_signup_enabled() bool {
	return setting_effective("signup_enabled") == "true"
}

// reg_preferences is the upsert definition for the user.db preferences table
// (name → value): language, theme, and the user's other own settings.
var reg_preferences = upsert_def{"preferences", []string{"name"}, []string{"value"}}

// user_preferences_load loads all preferences for a user
func user_preferences_load(u *User) map[string]string {
	prefs := map[string]string{}
	db := db_user(u, "user")
	defer db.close()
	rows, err := db.rows("select * from preferences")
	if err != nil {
		return prefs
	}
	for _, row := range rows {
		if name, ok := row["name"].(string); ok {
			if value, ok := row["value"].(string); ok {
				prefs[name] = value
			}
		}
	}
	for _, obsolete := range []string{"style_preset", "border_radius"} {
		if _, exists := prefs[obsolete]; exists {
			// Deprecated keys no longer written by any code — nothing can
			// resurrect them, and each host cleans its own copy on load.
			db.exec("delete from preferences where name = ?", obsolete)
			delete(prefs, obsolete)
		}
	}
	return prefs
}

// user_preference_get returns a user preference or default
func user_preference_get(u *User, name, def string) string {
	if u == nil {
		return def
	}
	if v, ok := u.Preferences[name]; ok {
		return v
	}
	return def
}

// preference_options lists the values core reads for each select-style
// preference; "theme" as a value defers to the theme's own declaration.
var preference_options = map[string][]string{
	"appearance":        {"light", "dark", "auto"},
	"density":           {"theme", "compact", "comfortable", "spacious"},
	"card":              {"theme", "flat", "raised"},
	"background":        {"theme", "off"},
	"font":              {"theme", "system", "serif", "dyslexia"},
	"font_size":         {"theme", "small", "normal", "large", "extra-large"},
	"date_format":       {"auto", "YYYY-MM-DD", "DD/MM/YYYY", "DD.MM.YYYY", "MM/DD/YYYY", "D MMM YYYY"},
	"time_format":       {"auto", "24h", "12h"},
	"timestamp_display": {"auto", "relative", "absolute"},
	"week_start":        {"auto", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"},
	"number_format":     {"auto", "1,000.00", "1.000,00", "1 000,00", "1'000.00", "1,00,000.00"},
	"units":             {"auto", "metric", "imperial", "usa"},
	// Where a location or a flight number links to; the first is the default.
	"maps":         {"openstreetmap", "google"},
	"flights":      {"flightradar24", "flightaware"},
	"restore.show": {"true", "false"},
}

// preference_default is what an unset select-style preference means: "auto"
// for the locale keys, which detect from the browser, and the first listed
// service for the link keys, which have nothing to detect from.
func preference_default(name string) string {
	switch name {
	case "maps", "flights":
		return preference_options[name][0]
	}
	return "auto"
}

// preference_gated reports whether a key is one core reads and renders -
// language, zone, theme and display - which only an app holding
// preferences/write may write. restore.show is read by core but is the home
// app's own flag, so it stays open and is only shape-checked.
func preference_gated(name string) bool {
	switch name {
	case "language", "last_language", "locale", "timezone", "last_timezone", "theme", "radius":
		return true
	case "restore.show":
		return false
	}
	_, ok := preference_options[name]
	return ok
}

// preference_validate checks a value for a key core reads. Any other key is
// the writing app's own and passes unchecked.
func preference_validate(u *User, name, value string) error {
	if options, ok := preference_options[name]; ok {
		if slices.Contains(options, value) {
			return nil
		}
		return fmt.Errorf("invalid value %q for preference %q", value, name)
	}
	switch name {
	case "language", "last_language", "locale":
		if value == "" || value == "auto" || valid(strings.ToLower(value), "locale") {
			return nil
		}
	case "timezone", "last_timezone":
		if value == "" || value == "auto" || valid(value, "timezone") {
			return nil
		}
	case "theme":
		if value == "" {
			return nil
		}
		if app, theme, ok := strings.Cut(value, ":"); ok && app_theme_get(u, app, theme) != nil {
			return nil
		}
	case "radius":
		if value == "theme" || match_theme_radius.MatchString(value) {
			return nil
		}
	default:
		return nil
	}
	return fmt.Errorf("invalid value %q for preference %q", value, name)
}

// user_preference_set sets a user preference.
func user_preference_set(u *User, name, value string) {
	db := db_user(u, "user")
	defer db.close()
	db.row_write(reg_preferences, map[string]any{"name": name, "value": value})
	if u.Preferences == nil {
		u.Preferences = map[string]string{}
	}
	u.Preferences[name] = value
}

// user_preference_delete deletes a user preference, returns true if it existed.
func user_preference_delete(u *User, name string) bool {
	if _, ok := u.Preferences[name]; !ok {
		return false
	}
	db := db_user(u, "user")
	defer db.close()
	db.row_remove(reg_preferences, map[string]any{"name": name})
	delete(u.Preferences, name)
	return true
}

// setting_get reads a stored setting, or def when there is none. Before the
// data directory is secured (data_secured), and when the settings database
// cannot be opened, every setting reads as def.
func setting_get(name string, def string) string {
	var s Setting
	db := setting_database()
	if db != nil && db.scan(&s, "select * from settings where name=?", name) {
		return s.Value
	}
	return def
}

// setting_database opens the settings database, or is nil before the data
// directory, which holds it, is secured (data_secured): nothing opens anything
// there by name until then.
func setting_database() *DB {
	if !data_secured.Load() {
		return nil
	}
	return db_open("db/settings.db")
}

// setting_effective resolves a setting as the settings API and UI do: stored
// value, else the registered default. Enforcement sites must use this rather
// than setting_get with an inline default that can disagree with the
// registration.
func setting_effective(name string) string {
	definition, exists := system_settings[name]
	if !exists {
		return setting_get(name, "")
	}
	return setting_get(name, definition.Default)
}

// setting_set stores a setting; it stores nothing before the data directory
// is secured, or when the settings database cannot be opened
// (setting_database).
func setting_set(name string, value string) {
	db := setting_database()
	if db == nil {
		return
	}
	db.exec("replace into settings ( name, value ) values ( ?, ? )", name, value)
}

// development_values is whether mochi.development.value answers the values
// set for it ([development] values, on where [development] apps names a
// directory of apps in development): a test harness sets an app's budgets,
// part sizes and throttles there rather than rewriting the app's source.
// Never on a production server, where every call answers its default.
var development_values bool

var api_development = sls.FromStringDict(sl.String("mochi.development"), sl.StringDict{
	"reread": sl.NewBuiltin("mochi.development.reread", api_development_reread),
	"value":  sl.NewBuiltin("mochi.development.value", api_development_value),
})

// mochi.development.reread(app) -> bool: On a development server, makes the calling user's next open of each of app's databases read the file's version afresh, so a file a test wound back a version is brought up to the app's schema by the next request, and answers True. app is an app's id, fingerprint or path. Everywhere else does nothing and answers False. For a test of an app's schema steps
func api_development_reread(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var name string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "app", &name); err != nil {
		return sl_error(fn, "syntax: <app: string>")
	}
	if !development_values {
		return sl.False, nil
	}
	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "not signed in")
	}
	app := app_by_any(user, name)
	if app == nil {
		return sl_error(fn, "no such app %q", name)
	}
	db_app_unready(user, app.id)
	return sl.True, nil
}

// development_setting is the system setting a development value of an app's
// is kept under, as a harness writes it: development/<app id>/<name>.
func development_setting(app string, name string) string {
	return "development/" + app + "/" + name
}

// development_account is the setting a development value of an app's is kept
// under for one account: development/<app id>/<name>@<uid>. A harness sets it
// for the users of the test it runs, so a value one test sets reaches only
// that test's users, and two tests on one server never read or put back each
// other's. "@" is in no name, so it is apart from every server-wide setting.
func development_account(app string, name string, uid string) string {
	return development_setting(app, name) + "@" + uid
}

// mochi.development.value(name, default) -> value: On a development server, the value set for the calling app under name, read as the type of default: an integer, a float, a boolean ("true" or "false") or a string. The value set for the account the call runs as (the system setting development/<app id>/<name>@<uid>) comes first, then the server's (development/<app id>/<name>). Everywhere else, and where none is set or it does not read as that type, default. For a test to change a budget, a part size or a throttle without changing the app's source
func api_development_value(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var name string
	var fallback sl.Value
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "name", &name, "default", &fallback); err != nil {
		return sl_error(fn, "syntax: <name: string>, <default: value>")
	}
	if !valid(name, "constant") {
		return sl_error(fn, "invalid name %q", name)
	}
	if !development_values {
		return fallback, nil
	}
	app := principal_app(t)
	db := setting_database()
	if app == nil || db == nil {
		return fallback, nil
	}
	// The account the call operates on: an action's caller (or the owner it
	// reads for), an event's recipient, a schedule's or a service call's user.
	// A call with none - an anonymous request on the app's own path, module
	// load - reads the server's value alone.
	var s Setting
	found := false
	if storage, err := principal_storage(t); err == nil && storage != nil {
		found = db.scan(&s, "select * from settings where name=?", development_account(app.id, name, storage.UID))
	}
	if !found && !db.scan(&s, "select * from settings where name=?", development_setting(app.id, name)) {
		return fallback, nil
	}
	value, ok := development_read(s.Value, fallback)
	if !ok {
		info("mochi.development.value %q of app %q: %q does not read as a %s; answering the default", name, app.id, s.Value, fallback.Type())
		return fallback, nil
	}
	return value, nil
}

// development_read reads a development value as the type of fallback.
func development_read(text string, fallback sl.Value) (sl.Value, bool) {
	text = strings.TrimSpace(text)
	switch fallback.(type) {
	case sl.Int:
		number, err := strconv.ParseInt(text, 10, 64)
		return sl.MakeInt64(number), err == nil
	case sl.Float:
		number, err := strconv.ParseFloat(text, 64)
		return sl.Float(number), err == nil
	case sl.Bool:
		switch text {
		case "true":
			return sl.True, true
		case "false":
			return sl.False, true
		}
		return fallback, false
	case sl.String:
		return sl.String(text), true
	}
	return fallback, false
}
