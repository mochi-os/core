#!/usr/bin/env python3
# Copyright © 2026 Mochisoft OÜ
# SPDX-License-Identifier: AGPL-3.0-only
# This file is part of Mochi, licensed under the GNU AGPL v3 with the
# Mochi Application Interface Exception - see license.txt and license-exception.md.

"""CI guard: every key in server/labels/en.conf must be translated in all
sibling <lang>.conf catalogs. Exits non-zero with a per-locale breakdown.

"Translated" means present and non-empty. A value identical to the English is
allowed only when every alphabetic word in the source is a keep-word - a brand
or protocol token, loanword, or colour name.

KEEP_WORDS is an inline copy of claude/scripts/i18n_glossary.py in the monorepo
(separate repo, so it cannot be imported). Keep the two in sync.
"""
import re
import sys
from pathlib import Path

LABELS = Path(__file__).resolve().parents[2] / "server" / "labels"

# Locales that are intentionally English (the source and its regional English
# variants) or are maintained as overlays on another base — never gap-checked.
# Mirrors conf-refresh.py's OVERLAY set in the monorepo.
OVERLAY = {"en", "en-us", "en-ca", "fr-ca", "es-ar", "zh-hk", "yue", "de-ch"}

# Lowercase alphabetic keep-words: brand/protocol nouns, loanwords, colours.
# Generated from claude/scripts/i18n_glossary.py by sync-mirrors.py; edit it there.
KEEP_WORDS = {
    "activitypub", "air", "android", "api", "apple", "apps", "backlog", "bluesky", "bug", "caldav",
    "carddav", "chat", "chess", "comptroller", "contacts", "crm", "data", "did", "disputes",
    "element", "email", "epic", "facebook", "feature", "fediverse", "feeds", "forums", "git",
    "github", "go", "google", "help", "home", "icalendar", "ics", "id", "invitations", "jabber",
    "jwt", "kanban", "lead", "lemmy", "mac", "market", "mastodon", "matcha", "matrix", "mbin",
    "megolm", "mentions", "menu", "messages", "microsoft", "mochi", "moderation", "nodeinfo",
    "normal", "notifications", "ntfy", "oauth", "offline", "oidc", "olm", "omemo", "paypal",
    "personal", "pgn", "piefed", "pipeline", "pkce", "points", "pushbullet", "qr", "replica",
    "roadmap", "rose", "rss", "saml", "server", "sgf", "sha", "sprint", "steel", "story", "stripe",
    "teal", "terracotta", "thunderbird", "ticket", "tickets", "url", "vcard", "version", "violet",
    "webdav", "webfinger", "wiki", "wikis", "x", "xmpp",
}

# Exact-string allowlist, checked before word matching. A digit-bearing
# token only matches here: _WORD finds alphabetic runs, so "libp2p" splits
# into "libp" and "p" and is in no word list. Mirrors KEEP_ENGLISH in the
# monorepo's claude/scripts/i18n_glossary.py — keep the two in sync.
# Generated from claude/scripts/i18n_glossary.py by sync-mirrors.py; edit it there.
KEEP_ENGLISH = frozenset({
    "API", "ActivityPub", "Air", "Android", "Apple", "Apps", "Backlog", "Bluesky", "Bug", "CRM",
    "CalDAV", "CardDAV", "Chat", "Chess", "Comptroller", "Contacts", "DAVx5", "DID", "Data",
    "Disputes", "Element", "Email", "Epic", "Facebook", "Feature", "Fediverse", "Feeds", "Forums",
    "Git", "GitHub", "Go", "Google", "Help", "Home", "ICS", "ID", "Invitations", "JWT", "Jabber",
    "Kanban", "Lead", "Lemmy", "Mac", "Market", "Mastodon", "Matcha", "Matrix", "Mbin", "Megolm",
    "Mentions", "Menu", "Messages", "Microsoft", "Mochi", "Moderation", "NodeInfo", "Normal",
    "Notifications", "OAuth", "OIDC", "OMEMO", "Offline", "Olm", "P2P", "PGN", "PKCE", "PayPal",
    "Personal", "PieFed", "Pipeline", "Points", "Pushbullet", "QR", "RSS", "Replica", "Roadmap",
    "Rose", "SAML", "SGF", "SHA", "Server", "Sprint", "Steel", "Story", "Stripe", "Teal",
    "Terracotta", "Thunderbird", "Ticket", "Tickets", "URL", "Version", "Violet", "WebDAV",
    "WebFinger", "Wiki", "Wikis", "X", "XMPP", "iCalendar", "libp2p", "ntfy", "vCard",
})

def _strip_placeholders(value):
    """Remove every {...} group, nested ICU constructs included - a regex stops at the first closing
    brace and leaves ` other {#m}}` behind. Mirrors i18n_glossary.py strip_placeholders; keep in sync."""
    out = []
    depth = 0
    for c in value:
        if c == "{":
            depth += 1
        elif c == "}":
            if depth:
                depth -= 1
            else:
                out.append(c)
        elif not depth:
            out.append(c)
    return "".join(out)


_WORD = re.compile(r"[A-Za-z]+")


def translatable(value):
    """False when stripping {placeholders} leaves no letters — "{listing}" and
    "{author}: {excerpt}" are pure substitution tokens, so the correct
    translation is the English string byte for byte. Mirrors real() in the
    monorepo's conf-refresh.py, which is why that checker accepts them."""
    return bool(re.search(r"[A-Za-z]", _strip_placeholders(value)))


# Cells where the English spelling IS the target language's word, so a value
# equal to the source is finished rather than missing. Scoped to one (locale,
# source) pair each, never to a word: "Interval" is Danish and Czech, but
# Polish wants "Interwał", Turkish "Aralık" and Finnish "Aikaväli". Mirrors
# KEEP_LOCALE in claude/scripts/i18n_glossary.py — keep the two in sync.
# Generated from claude/scripts/i18n_glossary.py by sync-mirrors.py; edit it there.
KEEP_LOCALE = frozenset({
    ("af", "Deal"), ("af", "Deals"), ("af", "Items"), ("af", "Medium"), ("af", "Model"),
    ("af", "Status"), ("ay", "Feed"), ("az", "Model"), ("az", "Status"), ("bs", "Feed"),
    ("bs", "Model"), ("bs", "Status"), ("ca", "Error"), ("ca", "Interval"), ("ca", "Model"),
    ("ca", "No"), ("ca", "Notes"), ("cs", "Finance"), ("cs", "Interval"), ("cs", "Model"),
    ("cy", "Model"), ("cy", "Tag"), ("da", "Feed"), ("da", "Interval"), ("da", "Model"),
    ("da", "Region"), ("da", "Status"), ("da", "Support"), ("da", "Type"), ("de", "Board"),
    ("de", "Domain"), ("de", "Feed"), ("de", "Handle"), ("de", "Name"), ("de", "Passkey"),
    ("de", "Region"), ("de", "Status"), ("de", "Support"), ("es", "Error"), ("es", "Feed"),
    ("es", "No"), ("es-419", "Error"), ("fr", "Contact"), ("fr", "Description"), ("fr", "Finance"),
    ("fr", "Notes"), ("fr", "Question"), ("fr", "Services"), ("fr", "Type"), ("ha", "Model"),
    ("hr", "Feed"), ("hr", "Model"), ("hr", "Status"), ("id", "Deal"), ("id", "Interval"),
    ("id", "Model"), ("id", "Proposal"), ("id", "Status"), ("id", "default"), ("it", "Feed"),
    ("it", "Handle"), ("it", "No"), ("it", "Passkey"), ("it", "Password"), ("jv", "Checklist"),
    ("jv", "Deal"), ("jv", "Feed"), ("jv", "Interval"), ("jv", "Listing"), ("jv", "Model"),
    ("jv", "Passkey"), ("jv", "Status"), ("ku", "Feed"), ("ku", "Model"), ("ku", "Passkey"),
    ("lo", "API key"), ("ms", "Deal"), ("ms", "Model"), ("ms", "Status"), ("mt", "Deal"),
    ("mt", "Deals"), ("mt", "Feed"), ("mt", "Password"), ("mt", "Status"), ("mt", "default"),
    ("my", "API key"), ("nb", "Region"), ("nb", "Status"), ("nb", "Type"), ("nl", "Checklist"),
    ("nl", "Contact"), ("nl", "Deal"), ("nl", "Deals"), ("nl", "Feed"), ("nl", "Handle"),
    ("nl", "In review"), ("nl", "Interval"), ("nl", "Items"), ("nl", "Model"), ("nl", "Open"),
    ("nl", "Retail"), ("nl", "Status"), ("nl", "Type"), ("nl-be", "Interval"), ("nl-be", "Model"),
    ("nl-be", "Type"), ("nn", "Open"), ("nn", "Region"), ("nn", "Status"), ("nn", "Type"),
    ("om", "Feed"), ("om", "Passkey"), ("pl", "Model"), ("pl", "Region"), ("pl", "Status"),
    ("pt", "Feed"), ("qu", "Feed"), ("qu", "default"), ("ro", "Calendar"), ("ro", "Card"),
    ("ro", "Contact"), ("ro", "Interval"), ("ro", "Model"), ("ro", "Retail"), ("si", "Model"),
    ("sk", "Interval"), ("sk", "Model"), ("sl", "Finance"), ("sl", "Interval"), ("sl", "Model"),
    ("sq", "Feed"), ("su", "Deal"), ("su", "Feed"), ("su", "Interval"), ("su", "Status"),
    ("sv", "Information"), ("sv", "Region"), ("sv", "Status"), ("sv", "Support"), ("tk", "Model"),
    ("tl", "API key"), ("tl", "Agile development"), ("tl", "Board"), ("tl", "Card"),
    ("tl", "Checklist"), ("tl", "Contact"), ("tl", "Deal"), ("tl", "Domain"), ("tl", "Error"),
    ("tl", "Feed"), ("tl", "Listing"), ("tl", "Model"), ("tl", "Passkey"), ("tl", "Password"),
    ("tl", "Retail"), ("tl", "Sprint board"), ("tl", "Status"), ("tl", "Username"),
    ("tl", "Verification code"), ("tl", "default"), ("tr", "Model"), ("uz", "Model"),
    ("yo", "Domain"), ("yo", "Feed"),
})


def keep_english(source, locale=None):
    """True when leaving `source` in English is acceptable (not a gap)."""
    source = source.strip()
    if source in KEEP_ENGLISH:
        return True
    if locale and (locale, source) in KEEP_LOCALE:
        return True
    words = _WORD.findall(_strip_placeholders(source))
    return bool(words) and all(w.lower() in KEEP_WORDS for w in words)


def parse(path):
    out = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        out[key.strip()] = value.strip()
    return out



# The smallest legitimate catalogue set, for a repo with no web/src/locales to
# measure against. Deliberately loose: it only has to catch a set that has
# COLLAPSED, not police a locale or two.
FLOOR = 90


def expected():
    """The locales this repo is supposed to carry, or None if nothing to
    measure against.

    The reference is this repo's OWN web/src/locales — the same locale set one
    layer up, and present in this checkout, which matters because CI checks out
    only this app. Overlay variants are dropped: they are Lingui fallbacks that
    legitimately have no .conf.
    """
    web = LABELS.parent / "web" / "src" / "locales"
    if not web.is_dir():
        return None
    return {d.name for d in web.iterdir() if d.is_dir() and d.name not in OVERLAY} or None


def missing_catalogues():
    """Locales that ought to exist here and do not.

    The key check below only inspects the .conf files it FINDS, so a repo that
    has lost its catalogues passes trivially and one carrying only en.conf
    passes vacuously — then prints "All server labels translated in every
    locale", which is not silence but a false statement. Air shipped with 2 of
    99 that way and neither gate objected.
    """
    have = {c.stem for c in LABELS.glob("*.conf")}
    want = expected()
    if want is None:
        return [f"only {len(have)} catalogues, below the {FLOOR} floor"] if len(have) < FLOOR else []
    return sorted(want - have)


def main():
    en = parse(LABELS / "en.conf")
    # Presence BEFORE keys: an absent catalogue is the larger failure, and the
    # key check cannot see it.
    gone = missing_catalogues()
    if gone:
        shown = ", ".join(gone[:8]) + (" ..." if len(gone) > 8 else "")
        print(f"Missing label catalogues: {len(gone)} — {shown}")
        return 1
    # A regional catalogue whose parent is present falls through to it key by
    # key (core's language_fallbacks strips subtags), so it is allowed to carry
    # only what differs - a verbatim copy of the parent overrides nothing and
    # pins this locale to a wording the parent may later change. Deliberately
    # narrow: zh-hans and zh-hant have no zh.conf, so they stay fully gated.
    # Mirrors conf_inherits in claude/scripts/i18n_glossary.py.
    present = {c.stem for c in LABELS.glob("*.conf")}
    inherits = {loc for loc in present if "-" in loc and loc.rsplit("-", 1)[0] in present}
    failures = {}
    for conf in sorted(LABELS.glob("*.conf")):
        if conf.stem in OVERLAY or conf.stem in inherits:
            continue
        translated = parse(conf)
        missing = []
        for key, en_value in en.items():
            # Nothing to translate and nothing to miss: resolve_label falls back
            # through language_fallbacks to "en", so an absent placeholder-only
            # key renders the same string in every language. conf-refresh.py
            # skips these the same way.
            if not translatable(en_value):
                continue
            value = translated.get(key, "")
            if not value:
                missing.append(key)
            elif value == en_value and not keep_english(en_value, conf.stem):
                missing.append(key)
        if missing:
            failures[conf.stem] = missing
    if failures:
        total = sum(len(v) for v in failures.values())
        print(f"Untranslated server labels: {total} across {len(failures)} locales")
        for lang in sorted(failures):
            keys = failures[lang]
            print(f"  {lang}: {len(keys)} missing (e.g. {', '.join(keys[:5])})")
        return 1
    print("All server labels translated in every locale.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
