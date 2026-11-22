// Mochi server: the Windows data directory's DACL keeps the server's own
// account and the Mochi service's, leaves an owner nothing but READ_CONTROL,
// and the directory is refused when it is a link, or holds a link or an entry
// another account owns.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"testing"
)

func TestDirectoriesDescriptorKeepsTheServersAccount(t *testing.T) {
	base := "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;RC;;;OW)"
	if got := directories_descriptor("S-1-5-18"); got != base {
		t.Errorf("as LocalSystem the descriptor is %q, want %q", got, base)
	}
	if got := directories_descriptor(); got != base {
		t.Errorf("with no account the descriptor is %q, want %q", got, base)
	}
	account := "S-1-5-21-1004336348-1177238915-682003330-1001"
	if got := directories_descriptor(account); got != base+"(A;OICI;FA;;;"+account+")" {
		t.Errorf("as %s the descriptor is %q, which does not give it full control", account, got)
	}
}

// An administrator's run names its own account and the service's, so neither
// locks the other out; each is named once, and LocalSystem not at all, as SY
// is already there.
func TestDirectoriesDescriptorNamesEveryAccountOnce(t *testing.T) {
	base := "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;RC;;;OW)"
	administrator := "S-1-5-21-1004336348-1177238915-682003330-500"
	service := "S-1-5-80-1913148863-3492339771-4165695881-2087618961-4109116736"
	for _, c := range []struct {
		accounts []string
		want     string
	}{
		{[]string{administrator, service}, base + "(A;OICI;FA;;;" + administrator + ")(A;OICI;FA;;;" + service + ")"},
		{[]string{administrator, "S-1-5-18"}, base + "(A;OICI;FA;;;" + administrator + ")"},
		{[]string{"S-1-5-18", "S-1-5-18"}, base},
		{[]string{service, service}, base + "(A;OICI;FA;;;" + service + ")"},
		{[]string{administrator, service, administrator, "", service}, base + "(A;OICI;FA;;;" + administrator + ")(A;OICI;FA;;;" + service + ")"},
	} {
		if got := directories_descriptor(c.accounts...); got != c.want {
			t.Errorf("for %q the descriptor is %q, want %q", c.accounts, got, c.want)
		}
	}
}

// An account that created the directory or an entry in it before the lock
// owns it, and an owner has implicit READ_CONTROL and WRITE_DAC unless an
// OWNER RIGHTS entry says otherwise.
func TestDirectoriesDescriptorLeavesAnOwnerOnlyReadControl(t *testing.T) {
	for _, accounts := range [][]string{{"S-1-5-18"}, {"S-1-5-21-1004336348-1177238915-682003330-1001", "S-1-5-19"}} {
		if got := directories_descriptor(accounts...); !strings.Contains(got, "(A;OICI;RC;;;OW)") {
			t.Errorf("for %q the descriptor is %q, which leaves an owner WRITE_DAC", accounts, got)
		}
	}
}

// The service manager reports a service's account under names that
// LookupAccountName does not all take: LocalSystem, an empty name, the
// NT AUTHORITY service accounts without their space, and .\ for this
// computer.
func TestDirectoriesServiceAccountNames(t *testing.T) {
	for _, c := range []struct {
		start, sid, name string
	}{
		{"", "S-1-5-18", ""},
		{"LocalSystem", "S-1-5-18", ""},
		{"localsystem", "S-1-5-18", ""},
		{`.\LocalSystem`, "S-1-5-18", ""},
		{`NT AUTHORITY\SYSTEM`, "S-1-5-18", ""},
		{`NT AUTHORITY\LocalSystem`, "S-1-5-18", ""},
		{`NT AUTHORITY\LocalService`, "S-1-5-19", ""},
		{`nt authority\LOCAL SERVICE`, "S-1-5-19", ""},
		{`NT AUTHORITY\NetworkService`, "S-1-5-20", ""},
		{`NT AUTHORITY\NETWORK SERVICE`, "S-1-5-20", ""},
		{`NT AUTHORITY\IUSR`, "", `NT AUTHORITY\IUSR`},
		{`NT SERVICE\mochi-server`, "", `NT SERVICE\mochi-server`},
		{`.\mochi`, "", `HOST\mochi`},
		{`EXAMPLE\mochi`, "", `EXAMPLE\mochi`},
		{`EXAMPLE\mochi$`, "", `EXAMPLE\mochi$`},
		{"mochi@example.com", "", "mochi@example.com"},
		{"mochi", "", "mochi"},
	} {
		sid, name := directories_service_account(c.start, "HOST")
		if sid != c.sid || name != c.name {
			t.Errorf("service account %q: sid %q and name %q, want %q and %q", c.start, sid, name, c.sid, c.name)
		}
	}
}

func TestDirectoriesTrustedOwners(t *testing.T) {
	user := "S-1-5-21-1004336348-1177238915-682003330-1001"
	service := "S-1-5-80-1913148863-3492339771-4165695881-2087618961-4109116736"
	other := "S-1-5-21-1004336348-1177238915-682003330-1002"
	accounts := []string{user, service}
	for _, c := range []struct {
		owner    string
		accounts []string
		trusted  bool
	}{
		{"S-1-5-18", accounts, true},     // SYSTEM
		{"S-1-5-32-544", accounts, true}, // Administrators
		{user, accounts, true},           // the server's account
		{service, accounts, true},        // the service's account
		{service, []string{user}, false},
		{other, accounts, false},
		{"S-1-5-32-545", accounts, false}, // Users
		{"S-1-1-0", accounts, false},      // Everyone
		{"S-1-3-4", accounts, false},      // OWNER RIGHTS
		{"", accounts, false},
		{"", []string{""}, false},
		{"", nil, false},
		{other, nil, false},
	} {
		if got := directories_trusted(c.owner, c.accounts); got != c.trusted {
			t.Errorf("owner %q for a server naming %q: trusted = %v, want %v", c.owner, c.accounts, got, c.trusted)
		}
	}
}

func TestDirectoriesEntryRefusesLinksAndForeignOwners(t *testing.T) {
	user := "S-1-5-21-1004336348-1177238915-682003330-1001"
	other := "S-1-5-21-1004336348-1177238915-682003330-1002"
	accounts := []string{user}
	path := `C:\ProgramData\Mochi\data\db`
	if err := directories_entry(path, false, false, "S-1-5-18", `NT AUTHORITY\SYSTEM`, accounts); err != nil {
		t.Errorf("SYSTEM's directory is refused: %v", err)
	}
	if err := directories_entry(path, false, false, user, "", accounts); err != nil {
		t.Errorf("the server's own directory is refused: %v", err)
	}
	err := directories_entry(path, false, true, "S-1-5-18", "", accounts)
	if err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "reparse point") || !strings.Contains(err.Error(), "remove it from the data directory") {
		t.Errorf("a junction owned by SYSTEM: err = %v, want a refusal naming %s as a reparse point to remove", err, path)
	}
	err = directories_entry(path, false, false, other, `HOST\mallory`, accounts)
	if err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), `HOST\mallory (`+other+`)`) {
		t.Errorf("another account's directory: err = %v, want a refusal naming %s and its owner", err, path)
	}
	if err := directories_entry(path, false, false, other, "", accounts); err == nil || !strings.Contains(err.Error(), "owned by "+other+",") {
		t.Errorf("an unresolved owner: err = %v, want a refusal naming its SID", err)
	}
	if err := directories_entry(path, false, false, "", "", accounts); err == nil || !strings.Contains(err.Error(), "owned by no account") {
		t.Errorf("no owner: err = %v, want a refusal", err)
	}
}

// Whoever may write to a junction at the data directory may point it
// elsewhere, and the server keeps opening the data directory by the link's
// path, so a link there is refused whoever owns it, with the setting that
// names the directory without one.
func TestDirectoriesEntryRefusesALinkAtTheDataDirectory(t *testing.T) {
	path := `C:\ProgramData\Mochi\data`
	err := directories_entry(path, true, true, "S-1-5-18", "", nil)
	if err == nil || !strings.Contains(err.Error(), path+" is a reparse point") || !strings.Contains(err.Error(), "set data in the [directories] section of mochi.conf") {
		t.Errorf("a junction at the data directory owned by SYSTEM: err = %v, want a refusal pointing at [directories] data in mochi.conf", err)
	}
	if err := directories_entry(path, true, false, "S-1-5-18", "", nil); err != nil {
		t.Errorf("SYSTEM's data directory is refused: %v", err)
	}
	if err := directories_entry(path, true, false, "S-1-5-32-545", "", nil); err == nil || !strings.Contains(err.Error(), "owned by S-1-5-32-545,") {
		t.Errorf("a data directory owned by Users: err = %v, want a refusal", err)
	}
}

// Pinned at source level: the Windows lock cannot run here. Every run locks,
// with the service's account named as well as its own; a lock that fails or
// refuses the directory stops the server and reaches the service's operator,
// and the data directory and every entry in it are read through one handle
// that does not follow a link, both before and after setting the DACL.
func TestDirectoriesSecureStopsTheServerAndRunsInEveryMode(t *testing.T) {
	source, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func main_serve(")
	call := strings.Index(body, "protected, err := directories_secure(data_dir)\n\tif err != nil {")
	if call < 0 {
		t.Fatal("main_serve does not check directories_secure's error")
	}
	branch := body[call:]
	branch = branch[:strings.Index(branch, "\n\t}")]
	if !strings.Contains(branch, "return 1") {
		t.Errorf("main_serve runs on after the data directory cannot be secured:\n%s", branch)
	}
	if !strings.Contains(branch, `main_failure("Unable to secure the data directory: %v", directories_hint(err))`) {
		t.Errorf("a refused data directory does not reach the Windows event log, saying how to run the server when access is denied:\n%s", branch)
	}
	// The service's log file is in the data directory, so it is opened only
	// once the directory is checked and locked, and before anything else
	// writes there.
	redirect := strings.Index(body, "windows_service_redirect_logs()")
	if redirect < call || strings.LastIndex(body, "windows_service_redirect_logs()") != redirect {
		t.Errorf("the service log is redirected before the data directory is secured, or more than once: secure@%d redirect@%d", call, redirect)
	}
	if run := strings.Index(body, "run_dir_create()"); run < redirect {
		t.Errorf("the service log is redirected after the data directory is written to: redirect@%d run@%d", redirect, run)
	}
	warning := strings.Index(body, "if !protected {")
	if warning < redirect {
		t.Errorf("a data directory that cannot be protected is not warned of in the service log: redirect@%d warning@%d", redirect, warning)
	}
	failure := static_function_source(t, string(source), "func main_failure(")
	if !strings.Contains(failure, "windows_service_event(") {
		t.Errorf("main_failure does not write to the Windows event log:\n%s", failure)
	}

	source, err = os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	body = static_function_source(t, text, "func directories_secure(")
	if strings.Contains(text, "IsWindowsService") {
		t.Errorf("directories_secure leaves the directory alone outside the service")
	}
	service := strings.Index(body, "accounts, err := directories_accounts()")
	first := strings.Index(body, "directories_check(dir, accounts)")
	unprotected := strings.Index(body, "if !persistent {\n\t\treturn false, nil\n\t}")
	lock := strings.Index(body, "windows.SetNamedSecurityInfo(")
	last := strings.LastIndex(body, "directories_check(dir, accounts)")
	if service < 0 || service > lock || !strings.Contains(body, "directories_descriptor(accounts...)") {
		t.Errorf("directories_secure does not name the service's account in the DACL: service@%d lock@%d", service, lock)
	}
	accounts := static_function_source(t, text, "func directories_accounts(")
	user := strings.Index(accounts, "windows.GetCurrentProcessToken().GetTokenUser()")
	if user < 0 || strings.Index(accounts, "directories_service()") < user {
		t.Errorf("directories_accounts does not name the server's account and the service's:\n%s", accounts)
	}
	if first < 0 || first > lock || last < lock {
		t.Errorf("directories_secure does not check the directory before and after the lock: first@%d lock@%d last@%d", first, lock, last)
	}
	if unprotected < first || unprotected > lock {
		t.Errorf("directories_secure does not leave a volume without access control lists unlocked: first@%d unprotected@%d lock@%d", first, unprotected, lock)
	}
	if strings.Contains(text, "directories_resolve") || strings.Contains(text, "GetFinalPathNameByHandle") {
		t.Errorf("directories_secure still follows a junction at the data directory")
	}
	body = static_function_source(t, text, "func directories_check(")
	if !strings.Contains(body, "directories_refuse(dir, dir == data_dir, object, accounts)") || !strings.Contains(body, "directories_refuse(path, false, object, accounts)") {
		t.Errorf("directories_check does not refuse the data directory as itself and its entries as entries:\n%s", body)
	}
	// One handle for the attributes, the volume and the owner: an owner read
	// by name follows a link put in place since the attributes were read.
	body = static_function_source(t, text, "func directories_read(")
	for _, want := range []string{
		"windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT",
		"windows.GetFileInformationByHandle(handle,",
		"object.attributes = information.FileAttributes",
		"object.links = information.NumberOfLinks",
		"windows.GetVolumeInformationByHandle(handle,",
		"windows.FILE_PERSISTENT_ACLS",
		"windows.GetSecurityInfo(handle,",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("directories_read does not read through its one handle: %q missing", want)
		}
	}
	for _, refused := range []string{"os.Lstat(", "GetNamedSecurityInfo("} {
		if strings.Contains(text, refused) {
			t.Errorf("the data directory check reads by name with %s", refused)
		}
	}
	body = static_function_source(t, text, "func directories_service(")
	open := strings.Index(body, "windows.OpenSCManager(nil, nil, windows.SC_MANAGER_CONNECT)")
	query := strings.Index(body, "windows.OpenService(manager, name, windows.SERVICE_QUERY_CONFIG)")
	parse := strings.Index(body, "directories_service_account(windows.UTF16PtrToString(config.ServiceStartName),")
	lookup := strings.Index(body, "windows.LookupSID(")
	if open < 0 || query < open || parse < query || lookup < parse {
		t.Errorf("directories_service does not read the service's account from the service manager: open@%d query@%d parse@%d lookup@%d", open, query, parse, lookup)
	}
}

// Pinned at source level: the Windows service cannot run here. The installer
// ships mochi.conf.default, and the server makes mochi.conf from it before
// reading it, only at the installer's path. Any local account may create
// either while it is missing, so the default is checked before it is copied
// (ini_create, tested by its callback) and the configuration before it is
// read, whether it was just made or was there already, and a refusal stops
// the server and reaches the Windows event log.
func TestServerCreatesTheWindowsConfigurationBeforeReadingIt(t *testing.T) {
	source, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func main_serve(")
	guard := strings.Index(body, `if runtime.GOOS == "windows" && config_file == default_config {`)
	create := strings.Index(body, "if err := ini_create(config_file, ini_check); err != nil {\n\t\t\tmain_failure(\"Unable to create configuration file %s: %v\", config_file, err)\n\t\t\treturn 1\n\t\t}")
	check := strings.Index(body, "if err := ini_check(config_file); err != nil {\n\t\t\tmain_failure(\"Unable to read configuration file: %v\", err)\n\t\t\treturn 1\n\t\t}\n\t}")
	load := strings.Index(body, "ini_load(config_file)")
	if guard < 0 || create < guard || check < create || load < check {
		t.Errorf("main_serve does not check and create the Windows configuration at the installer's path, stopping on a refusal, before reading it: guard@%d create@%d check@%d load@%d", guard, create, check, load)
	}

	// The configuration and the default are read as themselves, through the
	// one handle the data directory's entries are, and judged by the accounts
	// its DACL names. A missing file is an error, not a pass: the path could be
	// filled between the check and the read.
	source, err = os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	body = static_function_source(t, string(source), "func ini_check(")
	accounts := strings.Index(body, "accounts, err := directories_accounts()")
	read := strings.Index(body, "object, err := directories_read(path)\n\tif err != nil {\n\t\treturn fmt.Errorf(")
	refusal := strings.Index(body, "return ini_refusal(path, object.attributes, object.links, owner, directories_account(object.owner, accounts), accounts)")
	if accounts < 0 || read < accounts || refusal < read {
		t.Errorf("ini_check does not judge what directories_read reads by the accounts the data directory names: accounts@%d read@%d refusal@%d\n%s", accounts, read, refusal, body)
	}
	if strings.Contains(body, "ErrNotExist") {
		t.Errorf("ini_check passes a missing file:\n%s", body)
	}
	source, err = os.ReadFile("directories_secure_other.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(source), "func ini_check(_ string) error { return nil }") {
		t.Errorf("ini_check refuses something off Windows")
	}
}

// A run neither elevated nor as the service cannot read or lock a data
// directory the service has locked, and stopped with a bare "Access is
// denied"; that refusal now says how to run it, and no other does.
func TestDirectoriesDenialSaysHowToRun(t *testing.T) {
	denied := errors.New("Access is denied.")
	other := errors.New("The process cannot access the file because it is being used by another process.")
	path := `C:\ProgramData\Mochi\data`
	hint := "; run it elevated, or as the service"
	for _, c := range []struct {
		name string
		err  error
		want string
	}{
		{"the check before the lock", fmt.Errorf("read %s: %w", path, denied), "read " + path + ": Access is denied" + hint},
		{"the lock", fmt.Errorf("set data directory DACL on %s: %w", path, denied), "set data directory DACL on " + path + ": Access is denied" + hint},
		{"creating it", fmt.Errorf("create %s: %w", path, &fs.PathError{Op: "mkdir", Path: path, Err: denied}), "create " + path + ": mkdir " + path + ": Access is denied" + hint},
		{"an entry in it", fmt.Errorf("read %s: %w", path+`\db`, denied), "read " + path + `\db: Access is denied` + hint},
		{"another failure", fmt.Errorf("read %s: %w", path, other), "read " + path + ": " + other.Error()},
		{"a refusal", errors.New(path + " is owned by S-1-5-32-545, not by SYSTEM"), path + " is owned by S-1-5-32-545, not by SYSTEM"},
	} {
		got := directories_denial(c.err, denied)
		if got == nil || got.Error() != c.want {
			t.Errorf("%s: %v, want %q", c.name, got, c.want)
		}
	}
	if got := directories_denial(nil, denied); got != nil {
		t.Errorf("no failure: %v, want nil", got)
	}

	// Pinned at source level: Windows's access denied is the denial.
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	if body := static_function_source(t, string(source), "func directories_hint("); !strings.Contains(body, "return directories_denial(err, windows.ERROR_ACCESS_DENIED)") {
		t.Errorf("directories_hint does not look for Windows's access denied:\n%s", body)
	}
}
