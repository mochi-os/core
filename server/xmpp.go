// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: XMPP client
//
// A linked XMPP account, signed in with the user's address and password. The
// protocol has no token to keep, so the password is kept, and the manager
// holds one connection per linked account for as long as it is linked: the
// server is found by its SRV records, the stream secured by TLS, the account
// authenticated by SCRAM where the server offers it and PLAIN otherwise.
//
// While it runs, the session takes copies of what the account's other clients
// send and receive (carbons), reads from the server's archive what arrived
// since it last ran, joins the rooms the account has bookmarked, and hands
// everything to the chat functions as conversation events (conversations.go):
// messages and their corrections and retractions, typing, delivery receipts and
// read markers, presence, and room invitations. It sends the same kinds the
// other way, shows the user's presence as they share it, and answers the
// receipts other clients ask for, which only say a message arrived.

package main

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"mellium.im/sasl"
	"mellium.im/xmlstream"
	"mellium.im/xmpp"
	"mellium.im/xmpp/dial"
	"mellium.im/xmpp/jid"
)

// xmpp_connect_timeout bounds finding the server and negotiating the stream.
const xmpp_connect_timeout = 30 * time.Second

// xmpp_query_timeout bounds a request to the server or a room. A variable so
// tests can lower it.
var xmpp_query_timeout = 20 * time.Second

// xmpp_left_seconds is how long a session sets aside what a room it left or
// gave up joining still says (depart): an answer that comes after a join
// timed out, or the room's word on the leave, which is no contact's presence.
const xmpp_left_seconds = 300

// xmpp_pause is how long after the last keystroke the other side is told the
// user stopped typing, since chat says only that they are typing.
var xmpp_pause = 10 * time.Second

// How much of the archive a session reads: the latest messages when the
// account is first linked, and in pages up to a bound after that.
const (
	xmpp_archive_first = 100
	xmpp_archive_page  = 50
	xmpp_archive_pages = 20
)

// The client's identity and features, as service discovery and the presence's
// capabilities hash announce them, so that others ask for receipts and markers.
const xmpp_node = "https://mochi-os.org"

var xmpp_features = []string{
	"http://jabber.org/protocol/caps",
	"http://jabber.org/protocol/chatstates",
	"http://jabber.org/protocol/disco#info",
	"jabber:x:conference",
	"jabber:x:oob",
	"eu.siacs.conversations.axolotl.devicelist+notify",
	"urn:xmpp:chat-markers:0",
	"urn:xmpp:message-correct:0",
	"urn:xmpp:message-retract:1",
	"urn:xmpp:ping",
	"urn:xmpp:receipts",
	"urn:xmpp:omemo:2:devices+notify",
	"urn:xmpp:reply:0",
}

// xmpp_dial opens the connection to an address's server: the SRV records
// decide the host and whether TLS is immediate, and the dialer's control hook
// refuses a private address as every outbound request does. A variable so
// tests can hand over a connection of their own.
var xmpp_dial = func(ctx context.Context, address jid.JID) (net.Conn, error) {
	dialer := dial.Dialer{
		Dialer: net.Dialer{
			Timeout: 10 * time.Second,
			Control: func(network string, address string, _ syscall.RawConn) error {
				return url_address_allowed(address)
			},
		},
		TLSConfig: &tls.Config{ServerName: address.Domainpart()},
	}
	return dialer.Dial(ctx, "tcp", address)
}

// xmpp_address reads the address a user typed as a bare JID.
func xmpp_address(text string) (jid.JID, error) {
	text = strings.TrimPrefix(strings.TrimSpace(text), "xmpp:")
	address, err := jid.Parse(text)
	if err != nil || address.Localpart() == "" || address.Domainpart() == "" {
		return jid.JID{}, fmt.Errorf("invalid address")
	}
	return address.Bare(), nil
}

// xmpp_session opens an authenticated session for an account.
func xmpp_session(ctx context.Context, address jid.JID, password string) (*xmpp.Session, error) {
	ctx, cancel := context.WithTimeout(ctx, xmpp_connect_timeout)
	defer cancel()
	conn, err := xmpp_dial(ctx, address)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", linked_unreachable, err)
	}
	session, err := xmpp.NewClientSession(ctx, address, conn,
		xmpp.StartTLS(&tls.Config{ServerName: address.Domainpart()}),
		xmpp.SASL("", password, sasl.ScramSha256Plus, sasl.ScramSha1Plus, sasl.ScramSha256, sasl.ScramSha1, sasl.Plain),
		xmpp.BindResource(),
	)
	if err != nil {
		conn.Close()
		if xmpp_refused(err) {
			return nil, linked_signed_out
		}
		return nil, fmt.Errorf("the session could not be started: %w", err)
	}
	return session, nil
}

// xmpp_refused reports whether a negotiation error is the server refusing
// the credential.
func xmpp_refused(err error) bool {
	text := err.Error()
	for _, condition := range []string{"not-authorized", "credentials-expired", "account-disabled", "invalid-authzid"} {
		if strings.Contains(text, condition) {
			return true
		}
	}
	return false
}

// xmpp_close ends a session and its connection: the stream's closing tag is
// written (xmpp_end), and the connection closed.
func xmpp_close(session *xmpp.Session) {
	xmpp_end(session)
	if conn := session.Conn(); conn != nil {
		conn.Close()
	}
}

// xmpp_end writes a session's closing tag and gives the other side five
// seconds to write its own, at which a Serve reading the session returns, or
// fails at the end of the five seconds. It may run while another goroutine is
// in Serve: the deadline is the connection's, whose methods may be called at
// once, where the session's SetCloseDeadline replaces the input context Serve
// reads with no lock held.
func xmpp_end(session *xmpp.Session) {
	if conn := session.Conn(); conn != nil {
		conn.SetDeadline(time.Now().Add(5 * time.Second))
	}
	session.Close()
}

// xmpp_link signs in once with the fields of the form - the address and the
// password - and answers the account and what to store, the password among it.
func xmpp_link(ctx context.Context, user *User, fields map[string]string) (*linked_profile, map[string]any, error) {
	address, err := xmpp_address(fields["address"])
	if err != nil {
		return nil, nil, err
	}
	if err := host_allowed(user, "", address.Domainpart()); err != nil {
		return nil, nil, err
	}
	session, err := xmpp_session(ctx, address, fields["password"])
	if err != nil {
		if err == linked_signed_out {
			return nil, nil, fmt.Errorf("the server did not accept the sign-in")
		}
		return nil, nil, err
	}
	go xmpp_close(session)
	bare := address.String()
	return &linked_profile{
			ID:      "xmpp:" + bare,
			Address: bare,
			Name:    address.Localpart(),
			URL:     "xmpp:" + bare,
			Server:  address.Domainpart(),
		}, map[string]any{
			"address":  bare,
			"password": fields["password"],
		}, nil
}

// xmpp_verify signs in once to check the credential.
func xmpp_verify(ctx context.Context, l *linked) error {
	address, err := xmpp_address(l.get("address"))
	if err != nil {
		return err
	}
	session, err := xmpp_session(ctx, address, l.get("password"))
	if err != nil {
		return err
	}
	go xmpp_close(session)
	return nil
}

// === Writing stanzas ===

// xmpp_escape writes text for an attribute or an element's content.
func xmpp_escape(text string) string {
	var b strings.Builder
	xml.EscapeText(&b, []byte(text))
	return b.String()
}

// xmpp_raw reads a stanza written as text exactly as it is written, so that
// each namespace is declared once where it is written; Go's resolving reader
// would repeat every declaration.
type xmpp_raw struct{ d *xml.Decoder }

func (r xmpp_raw) Token() (xml.Token, error) {
	t, err := r.d.RawToken()
	if err != nil {
		return nil, err
	}
	return xml.CopyToken(t), nil
}

func xmpp_reader(text string) xml.TokenReader {
	return xmpp_raw{d: xml.NewDecoder(strings.NewReader(text))}
}

// xmpp_text writes what a reader holds back as text, for an answer read
// whole: a decoder reading tokens leaves a field of its inner XML empty. Each
// element's namespace is written from its name, so the declarations it came
// with are dropped rather than repeated.
func xmpp_text(r xml.TokenReader) ([]byte, error) {
	var b bytes.Buffer
	e := xml.NewEncoder(&b)
	for {
		token, err := r.Token()
		if start, ok := token.(xml.StartElement); ok {
			start.Attr = slices.DeleteFunc(slices.Clone(start.Attr), func(a xml.Attr) bool {
				return a.Name.Space == "xmlns" || a.Name.Space == "" && a.Name.Local == "xmlns"
			})
			token = start
		}
		if token != nil {
			if failure := e.EncodeToken(token); failure != nil {
				return nil, failure
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	if err := e.Flush(); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

// xmpp_write writes a stanza on a handler's stream, which is how a handler
// answers: the session's own send methods wait for the handler to return.
func xmpp_write(w xmlstream.TokenWriter, text string) error {
	_, err := xmlstream.Copy(w, xmpp_reader(text))
	return err
}

// xmpp_caps is the capabilities hash of the client's identity and features.
func xmpp_caps() string {
	features := slices.Clone(xmpp_features)
	slices.Sort(features)
	text := "client/pc//Mochi<" + strings.Join(features, "<") + "<"
	sum := sha1.Sum([]byte(text))
	return base64.StdEncoding.EncodeToString(sum[:])
}

// === The stanzas read ===

type xmpp_reference struct {
	ID string `xml:"id,attr"`
}

// An xmpp_delay is when a message was sent, as whoever stamped it says
// (XEP-0203): a room for its history, a server for what it kept.
type xmpp_delay struct {
	Stamp string `xml:"stamp,attr"`
	From  string `xml:"from,attr"`
}

// An xmpp_moderation is a room's word that its moderator withdrew a message
// (XEP-0425).
type xmpp_moderation struct {
	By string `xml:"by,attr"`
}

type xmpp_forwarded struct {
	Delay   *xmpp_delay   `xml:"urn:xmpp:delay delay"`
	Message *xmpp_message `xml:"message"`
}

type xmpp_identifier struct {
	ID string `xml:"id,attr"`
	By string `xml:"by,attr"`
}

type xmpp_fallback struct {
	For    string `xml:"for,attr"`
	Bodies []struct {
		Start *int `xml:"start,attr"`
		End   *int `xml:"end,attr"`
	} `xml:"body"`
}

// An xmpp_message is a message with every part the session reads.
type xmpp_message struct {
	From    string  `xml:"from,attr"`
	To      string  `xml:"to,attr"`
	ID      string  `xml:"id,attr"`
	Type    string  `xml:"type,attr"`
	Body    string  `xml:"body"`
	Subject *string `xml:"subject"`

	Active    *struct{} `xml:"http://jabber.org/protocol/chatstates active"`
	Composing *struct{} `xml:"http://jabber.org/protocol/chatstates composing"`
	Paused    *struct{} `xml:"http://jabber.org/protocol/chatstates paused"`
	Inactive  *struct{} `xml:"http://jabber.org/protocol/chatstates inactive"`
	Gone      *struct{} `xml:"http://jabber.org/protocol/chatstates gone"`

	Request      *struct{}       `xml:"urn:xmpp:receipts request"`
	Received     *xmpp_reference `xml:"urn:xmpp:receipts received"`
	Markable     *struct{}       `xml:"urn:xmpp:chat-markers:0 markable"`
	Marked       *xmpp_reference `xml:"urn:xmpp:chat-markers:0 received"`
	Displayed    *xmpp_reference `xml:"urn:xmpp:chat-markers:0 displayed"`
	Acknowledged *xmpp_reference `xml:"urn:xmpp:chat-markers:0 acknowledged"`

	Replace *xmpp_reference `xml:"urn:xmpp:message-correct:0 replace"`
	Retract *struct {
		ID        string           `xml:"id,attr"`
		Moderated *xmpp_moderation `xml:"urn:xmpp:message-moderate:1 moderated"`
	} `xml:"urn:xmpp:message-retract:1 retract"`
	Fasten *struct {
		ID        string    `xml:"id,attr"`
		Retract   *struct{} `xml:"urn:xmpp:message-retract:0 retract"`
		Moderated *struct {
			By      string    `xml:"by,attr"`
			Retract *struct{} `xml:"urn:xmpp:message-retract:0 retract"`
		} `xml:"urn:xmpp:message-moderate:0 moderated"`
	} `xml:"urn:xmpp:fasten:0 apply-to"`
	Reply     *xmpp_reference `xml:"urn:xmpp:reply:0 reply"`
	Reactions *struct {
		ID    string   `xml:"id,attr"`
		Items []string `xml:"reaction"`
	} `xml:"urn:xmpp:reactions:0 reactions"`
	Nick      string            `xml:"http://jabber.org/protocol/nick nick"`
	Fallbacks []xmpp_fallback   `xml:"urn:xmpp:fallback:0 fallback"`
	Delay     *xmpp_delay       `xml:"urn:xmpp:delay delay"`
	Stanzas   []xmpp_identifier `xml:"urn:xmpp:sid:0 stanza-id"`
	Origin    *xmpp_reference   `xml:"urn:xmpp:sid:0 origin-id"`
	Links     []struct {
		URL string `xml:"url"`
	} `xml:"jabber:x:oob x"`

	Carbons []struct {
		XMLName   xml.Name
		Forwarded xmpp_forwarded `xml:"urn:xmpp:forward:0 forwarded"`
	} `xml:"urn:xmpp:carbons:2 received"`
	Sent []struct {
		Forwarded xmpp_forwarded `xml:"urn:xmpp:forward:0 forwarded"`
	} `xml:"urn:xmpp:carbons:2 sent"`
	Result *struct {
		Query     string         `xml:"queryid,attr"`
		ID        string         `xml:"id,attr"`
		Forwarded xmpp_forwarded `xml:"urn:xmpp:forward:0 forwarded"`
	} `xml:"urn:xmpp:mam:2 result"`

	Invitation *struct {
		Invite *struct {
			From string `xml:"from,attr"`
		} `xml:"invite"`
	} `xml:"http://jabber.org/protocol/muc#user x"`
	Conference *struct {
		JID string `xml:"jid,attr"`
	} `xml:"jabber:x:conference x"`

	// The elements an encrypted message is carried in, any of them.
	OMEMO   *omemo_element `xml:"eu.siacs.conversations.axolotl encrypted"`
	OMEMO2  *omemo_element `xml:"urn:xmpp:omemo:2 encrypted"`
	OpenPGP *struct{}      `xml:"urn:xmpp:openpgp:0 openpgp"`
	Legacy  *struct{}      `xml:"jabber:x:encrypted x"`

	// A device list someone's server tells of as it changes.
	Event *struct {
		Items struct {
			Node string       `xml:"node,attr"`
			Item []omemo_item `xml:"item"`
		} `xml:"items"`
	} `xml:"http://jabber.org/protocol/pubsub#event event"`

	// What the account's OMEMO device read of an encrypted message: its
	// body and the version it read it in, or that it carried only keys
	// (omemo.go); for one not encrypted for the device, when the device was
	// made; and for one the user's word on the sending device refused, why.
	opened    *string
	version   string
	transport bool
	made      int64
	refused   string
}

// encrypted reports whether a message's content is encrypted: by OMEMO, its
// successor, OpenPGP for XMPP or the legacy form. Such a message's body is
// only a fallback saying so.
func (m *xmpp_message) encrypted() bool {
	return m.OMEMO != nil || m.OMEMO2 != nil || m.OpenPGP != nil || m.Legacy != nil
}

// invitation reports whether a message invites to a room, through the room
// (XEP-0045) or directly (XEP-0249). Neither carries a body.
func (m *xmpp_message) invitation() bool {
	return (m.Invitation != nil && m.Invitation.Invite != nil) || (m.Conference != nil && m.Conference.JID != "")
}

// archived is the id a service gave the message in its archive: the
// account's own archive for a conversation, the room's for a room.
func (m *xmpp_message) archived(by string) string {
	for _, s := range m.Stanzas {
		if s.By == by {
			return s.ID
		}
	}
	return ""
}

// identifier is the id the apps know a message by, given the id an archive
// gave it: the id its sender's client gave it, else the stanza's, else the
// archive's.
func (m *xmpp_message) identifier(archive string) string {
	if m.Origin != nil && m.Origin.ID != "" {
		return m.Origin.ID
	}
	if m.ID != "" {
		return m.ID
	}
	return archive
}

// text is the message's body without the parts a fallback marks as being for
// clients that do not understand a reply: the quoted message. What the
// account's device read in OMEMO 2 is cut only by the fallbacks its envelope
// carried (omemo_apply). The original version carries none inside its
// encryption, and what the stanza carries outside it any server on the way
// can add, so a body read in it loses only the quote of the message it
// replies to, at its start, as the "> " lines a reply's fallback quotes.
func (m *xmpp_message) text() string {
	body := m.Body
	if m.opened != nil {
		body = *m.opened
	}
	legacy := m.opened != nil && m.version == omemo_legacy
	for _, f := range m.Fallbacks {
		if f.For != "urn:xmpp:reply:0" {
			continue
		}
		for _, b := range f.Bodies {
			if b.Start == nil || b.End == nil {
				continue
			}
			runes := []rune(body)
			start, end := *b.Start, *b.End
			if start < 0 || end > len(runes) || start >= end {
				continue
			}
			if legacy && (m.Reply == nil || start != 0 || !xmpp_quoted(string(runes[:end]))) {
				continue
			}
			body = string(runes[:start]) + string(runes[end:])
		}
	}
	return strings.TrimSpace(body)
}

// xmpp_quoted reports whether text is a quote as a reply's fallback writes
// it: lines each beginning with ">".
func xmpp_quoted(text string) bool {
	for _, line := range strings.Split(strings.TrimRight(text, "\n"), "\n") {
		if !strings.HasPrefix(line, ">") {
			return false
		}
	}
	return true
}

type xmpp_presence struct {
	From   string `xml:"from,attr"`
	Type   string `xml:"type,attr"`
	Show   string `xml:"show"`
	Status string `xml:"status"`
	User   *struct {
		Items    []xmpp_occupant `xml:"item"`
		Statuses []struct {
			Code string `xml:"code,attr"`
		} `xml:"status"`
		// Destroy says the room is being destroyed.
		Destroy *struct{} `xml:"destroy"`
	} `xml:"http://jabber.org/protocol/muc#user x"`
	Error *struct {
		Inner string     `xml:",innerxml"`
		Names []xml.Name `xml:",any"`
	} `xml:"error"`
}

// An xmpp_occupant is what a room says of someone in it: their address where
// it shows it, their affiliation and role, and a new nick.
type xmpp_occupant struct {
	JID         string `xml:"jid,attr"`
	Affiliation string `xml:"affiliation,attr"`
	Role        string `xml:"role,attr"`
	Nick        string `xml:"nick,attr"`
}

// codes are the status codes a room's presence carries.
func (p *xmpp_presence) codes() map[string]bool {
	out := map[string]bool{}
	if p.User != nil {
		for _, s := range p.User.Statuses {
			out[s.Code] = true
		}
	}
	return out
}

// ejection is the condition under which a room's word that the account is
// gone puts it out of the room: for good (xmpp_passing) as forbidden for a
// ban (301), not-allowed for a kick (307), its membership taken (321) or the
// room become for members (322), and item-not-found for the room destroyed;
// for now as service-unavailable for the room's service shutting down (332)
// and internal-server-error for a fault (333). None for a word with no reason,
// the room's answer to an unavailable of the session's own, nor for a nick
// changed (303): neither puts the account out of anything.
func (p *xmpp_presence) ejection() string {
	codes := p.codes()
	switch {
	case codes["301"]:
		return "forbidden"
	case codes["307"], codes["321"], codes["322"]:
		return "not-allowed"
	case p.User != nil && p.User.Destroy != nil:
		return "item-not-found"
	case codes["332"]:
		return "service-unavailable"
	case codes["333"]:
		return "internal-server-error"
	}
	return ""
}

// item is what a room's presence says of the occupant, or nil.
func (p *xmpp_presence) item() *xmpp_occupant {
	if p.User == nil || len(p.User.Items) == 0 {
		return nil
	}
	return &p.User.Items[0]
}

type xmpp_request struct {
	ID    string    `xml:"id,attr"`
	From  string    `xml:"from,attr"`
	Type  string    `xml:"type,attr"`
	Ping  *struct{} `xml:"urn:xmpp:ping ping"`
	Disco *struct {
		Node string `xml:"node,attr"`
	} `xml:"http://jabber.org/protocol/disco#info query"`
}

// An xmpp_head is the part of an answer every request reads: whether it
// failed, and how.
type xmpp_head struct {
	Type  string `xml:"type,attr"`
	Error *struct {
		Conditions []xml.Name `xml:",any"`
	} `xml:"error"`
}

func (h *xmpp_head) head() *xmpp_head { return h }

type xmpp_headed interface{ head() *xmpp_head }

// === The session ===

// An xmpp_client is a running session and what it keeps while it runs: the
// rooms joined and the nick in each, the ids it sent to rooms (a room echoes a
// message to its sender), the last markable message of each conversation, the
// pauses due after typing, the archive queries waiting for their results,
// the joins waiting for the room's answer and the requests waiting for
// theirs. What it hears goes to the app in order through a queue, so the
// stream is read while the app works.
type xmpp_client struct {
	l        *linked
	session  *xmpp.Session
	address  jid.JID
	lock     sync.Mutex
	rooms    map[string]string
	sent     map[string]int64
	markable map[string]string
	typing   map[string]*time.Timer
	queries  map[string]*xmpp_query
	answers  map[string]chan []byte
	joins    map[string]*xmpp_attempt
	// left holds when each room was left or given up (depart).
	left map[string]xmpp_departure
	// dropped holds the rooms the user has left while any of the session's
	// passes over the rooms the account keeps runs (rejoin), which join from
	// lists read before the leave and so join none of them; passes counts
	// those running, dropped going once none does.
	dropped map[string]bool
	passes  int
	// work takes what follows the session being put out of a room (oust),
	// done while the session runs (working).
	work chan func(context.Context)
	// outages holds each room's last putting the session out for now
	// (oust), from which its next is tried again.
	outages  map[string]xmpp_outage
	services map[string]string
	queue    chan xmpp_delivery
	// sequence counts the batches queued and the rooms departed, ordering
	// the two (emit, depart, current).
	sequence int64
	// done closes as the session ends.
	done  chan struct{}
	shown string
	// order keeps a join's presence and a leave's in the order they are
	// decided in: a join sends its presence only while its attempt is still
	// open, and a leave gives the attempt up and sends its unavailable,
	// each with order held (join, room_leave). Every hold releases it by
	// defer, however what holds it ends; one within a function goes through
	// ordered.
	order sync.Mutex
}

// ordered runs f with the session's order held, released however f ends: a
// panic in a send, recovered by the guard the caller runs under, would
// otherwise leave every later join and leave of the session waiting on it,
// and the session's end waiting on the sign-in pass that waits on it.
func (c *xmpp_client) ordered(f func()) {
	c.order.Lock()
	defer c.order.Unlock()
	f()
}

// An xmpp_outage is a room's last putting the session out for now (oust):
// when, and the step of the waits its trying again began at (xmpp_retry).
// One put out again having been in the room again for less than the longest
// wait begins a step further on, so a room that keeps doing so is asked less
// and less often, and at the longest wait once it is reached.
type xmpp_outage struct {
	at   time.Time
	step int
}

// An xmpp_departure is a room left or given up (depart): when, for how long
// what the room says after is set aside, and the session's sequence then, for
// which events queued before it to set aside (current).
type xmpp_departure struct {
	at       int64
	sequence int64
}

// An xmpp_delivery is events queued for the app, with the session's sequence as
// they were decided on.
type xmpp_delivery struct {
	events   []map[string]any
	sequence int64
}

// An xmpp_query is an archive query collecting its results.
type xmpp_query struct {
	events []map[string]any
}

// xmpp_run is the account's connection: a session is opened, the app told,
// presence sent, and every stanza handled until the stream ends. It returns
// when the connection fails, to be run again, or with linked_signed_out when
// the server refuses the credential.
func xmpp_run(ctx context.Context, l *linked, s *linked_session) error {
	address, err := xmpp_address(l.get("address"))
	if err != nil {
		return linked_signed_out
	}
	session, err := xmpp_session(ctx, address, l.get("password"))
	if err != nil {
		return err
	}
	done := make(chan struct{})
	c := &xmpp_client{l: l, session: session, address: address, rooms: map[string]string{}, sent: map[string]int64{}, markable: map[string]string{}, typing: map[string]*time.Timer{}, queries: map[string]*xmpp_query{}, answers: map[string]chan []byte{}, joins: map[string]*xmpp_attempt{}, left: map[string]xmpp_departure{}, dropped: map[string]bool{}, passes: 1, work: make(chan func(context.Context), 16), outages: map[string]xmpp_outage{}, services: map[string]string{}, queue: make(chan xmpp_delivery, 256), done: done}
	// What the session starts runs while it does, and ends before it does.
	var started sync.WaitGroup
	defer started.Wait()
	// The stream closes as the run ends, by a panic too, which would leave
	// it connected, its stanzas handled and what they bring dropped.
	defer xmpp_close(session)
	running, stop := context.WithCancel(ctx)
	defer stop()
	defer close(done)
	// A session stopped closes its stream, and Serve returns as the other side
	// closes its own; the loop below then closes the connection. What runs
	// on goroutines of the session's own is guarded, as nothing above it
	// would recover a panic, which would end the server: a panic in the
	// handling, the delivery or what follows signing in ends the session
	// instead, to be run again.
	go guard("XMPP session end", nil, func() {
		select {
		case <-ctx.Done():
			xmpp_end(session)
		case <-done:
		}
	})
	started.Go(func() {
		guard("XMPP session delivery", func() { xmpp_close(session) }, func() { c.deliver(done) })
	})
	defer c.stop()
	// The app hears that the session began and says whether the user's
	// presence is shared before any is sent.
	linked_inbound(l.user, l.id, "xmpp", []map[string]any{{"kind": "session"}})
	served := make(chan error, 1)
	go guard("XMPP session", func() { served <- fmt.Errorf("the session failed") }, func() {
		served <- session.Serve(xmpp.HandlerFunc(c.handle))
	})
	if err := c.announce(ctx, true); err != nil {
		xmpp_close(session)
		return err
	}
	s.client.Store(c)
	defer s.client.Store(nil)
	s.connected.Store(true)
	s.outage.Store(nil)
	started.Go(func() {
		guard("XMPP session start", func() { xmpp_close(session) }, func() { c.begin(running) })
	})
	started.Go(func() {
		guard("XMPP session work", func() { xmpp_close(session) }, func() { c.working(running) })
	})
	for {
		select {
		case err := <-served:
			xmpp_close(session)
			if ctx.Err() != nil {
				return nil
			}
			if err == nil || err == io.EOF {
				return linked_closed
			}
			return fmt.Errorf("%w: %v", linked_closed, err)
		case <-s.presence:
			c.announce(ctx, false)
		}
	}
}

// deliver hands the session's events to the app in the order they came, an
// invitation named as its room last named itself, and asks the rooms not yet
// asked once the events are delivered (invitations_rename).
func (c *xmpp_client) deliver(done chan struct{}) {
	for {
		select {
		case batch := <-c.queue:
			xmpp_delivering(batch.events)
			events := c.current(batch)
			if len(events) == 0 {
				continue
			}
			rooms := invitations_name(c.l.id, events)
			omemo_withdrawals(c.l.user, c.l.id, events)
			linked_inbound(c.l.user, c.l.id, "xmpp", events)
			invitations_rename(c.l.id, rooms, func(ctx context.Context, room jid.JID) string { return c.room_name(ctx, room.String()) }, c.emit)
		case <-done:
			return
		}
	}
}

// xmpp_delivering runs as the session's delivery takes a batch of events from
// the queue, before handing it on; tests hold one there.
var xmpp_delivering = func(events []map[string]any) {}

// current is a batch's events less those telling of a room the session has
// departed since the batch was decided on, with no join of it under way: the
// app, which asked for the leave, would take one for the room joined again
// (room_leave).
func (c *xmpp_client) current(batch xmpp_delivery) []map[string]any {
	c.lock.Lock()
	defer c.lock.Unlock()
	return slices.DeleteFunc(slices.Clone(batch.events), func(event map[string]any) bool {
		if event["kind"] != "room" || event["left"] == true {
			return false
		}
		conversation, _ := event["conversation"].(string)
		room := strings.TrimPrefix(conversation, "xmpp:")
		departure, departed := c.left[room]
		_, present := c.rooms[room]
		return departed && departure.sequence > batch.sequence && !present && c.joins[room] == nil
	})
}

// emit queues events for the app, decided on now (post).
func (c *xmpp_client) emit(events []map[string]any) {
	if len(events) == 0 {
		return
	}
	c.lock.Lock()
	c.sequence++
	sequence := c.sequence
	c.lock.Unlock()
	c.post(events, sequence)
}

// post queues events for the app, with the session's sequence as they were
// decided on, unless the session has ended, which stops the queue's reader.
func (c *xmpp_client) post(events []map[string]any, sequence int64) {
	if len(events) == 0 {
		return
	}
	select {
	case c.queue <- xmpp_delivery{events: events, sequence: sequence}:
	case <-c.done:
	}
}

// stop ends the pauses still due.
func (c *xmpp_client) stop() {
	c.lock.Lock()
	defer c.lock.Unlock()
	for _, timer := range c.typing {
		timer.Stop()
	}
}

// begin runs what follows signing in: copies of the account's other clients'
// traffic, what the archive holds since the session last ran, and the rooms.
func (c *xmpp_client) begin(ctx context.Context) {
	omemo_start(c.l.user, c.l.id)
	if err := c.query(ctx, `<iq xmlns="jabber:client" type="set"><enable xmlns="urn:xmpp:carbons:2"/></iq>`, &xmpp_head{}); err != nil {
		debug("XMPP account %s: carbons not enabled: %v", c.l.id, err)
	}
	c.catchup(ctx)
	c.rejoin(ctx, nil, 0)
}

// send writes a stanza from outside the handler. mellium is given a context
// it never sees cancelled: it watches the one a send is given, and one
// cancelled just after the send returns, as an action's is when it ends,
// can put the connection's write deadline in the past while another write
// is under way, failing it and, under TLS, every write after it.
func (c *xmpp_client) send(ctx context.Context, text string) error {
	return c.session.Send(context.WithoutCancel(ctx), xmpp_reader(text))
}

// query sends a request and reads its answer into into, failing on an error
// answer. The request goes as send writes, with a context mellium never sees
// end: a query can spend its time waiting behind another write, and the
// context it is given ending before its own write is done fails that write,
// and under TLS every write after it. The answer comes back to handle by the
// request's id, waited for until the query's own time is up.
func (c *xmpp_client) query(ctx context.Context, text string, into xmpp_headed) error {
	ctx, cancel := context.WithTimeout(ctx, xmpp_query_timeout)
	defer cancel()
	r := xmpp_reader(text)
	token, err := r.Token()
	if err != nil {
		return err
	}
	start, ok := token.(xml.StartElement)
	if !ok || start.Name.Local != "iq" {
		return fmt.Errorf("a request must be an iq")
	}
	id := uid()
	start.Attr = append(slices.DeleteFunc(slices.Clone(start.Attr), func(a xml.Attr) bool { return a.Name.Space == "" && a.Name.Local == "id" }), xml.Attr{Name: xml.Name{Local: "id"}, Value: id})
	waiting := make(chan []byte, 1)
	c.lock.Lock()
	c.answers[id] = waiting
	c.lock.Unlock()
	defer func() {
		c.lock.Lock()
		delete(c.answers, id)
		c.lock.Unlock()
	}()
	if err := c.session.SendElement(context.WithoutCancel(ctx), xmlstream.Inner(r), start); err != nil {
		return err
	}
	// A session that ends takes its questions with it, rather than leaving
	// each to wait out its time for an answer that cannot come.
	var answer []byte
	select {
	case answer = <-waiting:
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		return fmt.Errorf("the account is not connected")
	}
	if err := xml.Unmarshal(answer, into); err != nil {
		return err
	}
	if head := into.head(); head.Type == "error" {
		var names []xml.Name
		if head.Error != nil {
			names = head.Error.Conditions
		}
		return fmt.Errorf("the server answered %s", xmpp_refusal(names))
	}
	return nil
}

// handle reads one stanza. It runs with the stream held, so it answers on the
// handler's own stream and hands everything else on.
func (c *xmpp_client) handle(t xmlstream.TokenReadEncoder, start *xml.StartElement) error {
	d := xml.NewTokenDecoder(xmlstream.MultiReader(xmlstream.Token(*start), t))
	switch start.Name.Local {
	case "message":
		var m xmpp_message
		if err := d.Decode(&m); err != nil && err != io.EOF {
			return nil
		}
		c.message(t, &m)
	case "presence":
		var p xmpp_presence
		if err := d.Decode(&p); err != nil && err != io.EOF {
			return nil
		}
		c.presence(&p)
	case "iq":
		if waiting := c.awaited(start); waiting != nil {
			if answer, err := xmpp_text(d); err == nil {
				// Never held up: a second answer to one request is dropped.
				select {
				case waiting <- answer:
				default:
				}
			}
			return nil
		}
		var q xmpp_request
		if err := d.Decode(&q); err != nil && err != io.EOF {
			return nil
		}
		c.answer(t, &q)
	}
	return nil
}

// awaited is where an answer goes: the query waiting on the request it
// answers, by its id, or nil for a request of the server's own or an answer
// come after its query stopped waiting.
func (c *xmpp_client) awaited(start *xml.StartElement) chan []byte {
	kind, id := "", ""
	for _, a := range start.Attr {
		switch {
		case a.Name.Space != "":
		case a.Name.Local == "type":
			kind = a.Value
		case a.Name.Local == "id":
			id = a.Value
		}
	}
	if kind != "result" && kind != "error" {
		return nil
	}
	c.lock.Lock()
	defer c.lock.Unlock()
	return c.answers[id]
}

// answer replies to a request: a ping, a question about the client's features,
// and anything else is not offered here.
func (c *xmpp_client) answer(t xmlstream.TokenWriter, q *xmpp_request) {
	if q.Type != "get" && q.Type != "set" {
		return
	}
	to := ""
	if q.From != "" {
		to = ` to="` + xmpp_escape(q.From) + `"`
	}
	head := `<iq xmlns="jabber:client" id="` + xmpp_escape(q.ID) + `"` + to
	switch {
	case q.Type == "get" && q.Ping != nil:
		xmpp_write(t, head+` type="result"/>`)
	case q.Type == "get" && q.Disco != nil:
		var b strings.Builder
		b.WriteString(head + ` type="result"><query xmlns="http://jabber.org/protocol/disco#info"`)
		if q.Disco.Node != "" {
			b.WriteString(` node="` + xmpp_escape(q.Disco.Node) + `"`)
		}
		b.WriteString(`><identity category="client" type="pc" name="Mochi"/>`)
		for _, feature := range xmpp_features {
			b.WriteString(`<feature var="` + feature + `"/>`)
		}
		b.WriteString(`</query></iq>`)
		xmpp_write(t, b.String())
	default:
		xmpp_write(t, head+` type="error"><error type="cancel"><service-unavailable xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></iq>`)
	}
}

// message reads a message: copies from the account's other clients, a result
// of an archive query, or one that arrived for the account.
func (c *xmpp_client) message(t xmlstream.TokenWriter, m *xmpp_message) {
	from, err := jid.Parse(m.From)
	if m.From != "" && err != nil {
		return
	}
	own := m.From == "" || from.Equal(c.address)
	// A carbon or an archive result comes from the account's own address
	// only; from anyone else it is a forgery.
	if len(m.Carbons) > 0 || len(m.Sent) > 0 {
		if !own {
			return
		}
		for _, carbon := range m.Carbons {
			if inner := carbon.Forwarded.Message; inner != nil {
				c.emit(c.read(inner, carbon.Forwarded.Delay, false))
			}
		}
		for _, carbon := range m.Sent {
			if inner := carbon.Forwarded.Message; inner != nil {
				c.emit(c.read(inner, carbon.Forwarded.Delay, true))
			}
		}
		return
	}
	if m.Result != nil {
		c.result(m)
		return
	}
	if m.Type == "error" {
		return
	}
	// Someone's OMEMO device list as their server tells of it changing.
	if m.Event != nil && len(m.Event.Items.Item) > 0 {
		if d, err := omemo_device_of(c.l.user, c.l.id); err == nil {
			d.heard(context.Background(), from, m.Event.Items.Node, m.Event.Items.Item[0].Inner)
		}
		return
	}
	events := c.read(m, m.Delay, false)
	// A receipt asked for says the message arrived; it is not a read marker,
	// so the user's switches do not cover it. Whether one is owed is read
	// before the events are queued: their reader writes into them.
	receipt := false
	if m.Request != nil && m.ID != "" && m.Type != "groupchat" && !from.Bare().Equal(c.address) {
		for _, event := range events {
			if event["kind"] == "message" {
				receipt = true
				break
			}
		}
	}
	c.emit(events)
	if receipt {
		xmpp_write(t, `<message xmlns="jabber:client" to="`+xmpp_escape(m.From)+`" id="`+xmpp_escape(uid())+`"><received xmlns="urn:xmpp:receipts" id="`+xmpp_escape(m.ID)+`"/></message>`)
	}
}

// result files an archive result with the query that asked for it.
func (c *xmpp_client) result(m *xmpp_message) {
	c.lock.Lock()
	q := c.queries[m.Result.Query]
	c.lock.Unlock()
	if q == nil || m.Result.Forwarded.Message == nil {
		return
	}
	// The account's archive answers from the account's own address.
	if from, _ := jid.Parse(m.From); m.From != "" && !from.Equal(c.address) {
		return
	}
	events := c.read(m.Result.Forwarded.Message, m.Result.Forwarded.Delay, false)
	for _, event := range events {
		if event["kind"] == "message" && event["archive"] == "" {
			event["archive"] = m.Result.ID
		}
	}
	c.lock.Lock()
	q.events = append(q.events, events...)
	c.lock.Unlock()
}

// read turns a message into the events it carries. sent marks one the
// account sent from another client.
func (c *xmpp_client) read(m *xmpp_message, delay *xmpp_delay, sent bool) []map[string]any {
	from, err := jid.Parse(m.From)
	if err != nil {
		return nil
	}
	to, _ := jid.Parse(m.To)
	peer := from
	if sent || from.Bare().Equal(c.address) {
		sent = true
		peer = to
	}
	bare := peer.Bare().String()
	if bare == "" {
		return nil
	}
	c.lock.Lock()
	nick, room := c.rooms[bare]
	c.lock.Unlock()

	var conversation, sender, name, archive string
	own := sent
	if m.Type == "groupchat" {
		if !room {
			return nil
		}
		conversation = "xmpp:" + bare
		sender = "xmpp:" + from.String()
		name = from.Resourcepart()
		own = from.Resourcepart() == nick
		archive = m.archived(bare)
		if own {
			c.lock.Lock()
			_, echo := c.sent[m.ID]
			c.lock.Unlock()
			if echo {
				// The room's copy of what this session sent: only the id the
				// room gave it is news.
				if archive == "" {
					return nil
				}
				return []map[string]any{{"kind": "sent", "conversation": conversation, "id": m.ID, "archive": archive}}
			}
		}
	} else {
		conversation = "xmpp:" + bare
		if room {
			// A private message from someone in a room is had with them
			// as they are known there.
			conversation = "xmpp:" + peer.String()
		}
		sender = conversation
		if own {
			sender = "xmpp:" + c.address.String()
		}
		name = peer.Localpart()
		if room {
			name = peer.Resourcepart()
		}
		archive = m.archived(c.address.String())
	}
	if own {
		name = ""
	}
	// An encrypted message is read by the account's device: from the person
	// a room shows the sender to be, a room's message or a private one from
	// someone in it alike, and from the account itself where it sent it
	// from another client. One from someone the room shows only by their
	// nick is from nobody it can be read from: the room's own address is
	// not a person.
	if m.encrypted() {
		author, room_address, shown := peer.Bare(), "", true
		if m.Type == "groupchat" {
			room_address = bare
		}
		switch {
		case own:
			author = c.address
		case room:
			author, shown = omemo_sender(c.l.id, bare, from.Resourcepart())
		}
		if shown {
			omemo_read(c.l.user, c.l.id, m, author, room_address, archive)
		}
	}
	events := xmpp_events(m, delay, from, conversation, sender, name, archive, own)
	if len(events) == 0 || events[len(events)-1]["kind"] != "message" {
		return events
	}
	event := events[len(events)-1]
	if m.Markable != nil && !own && m.Type != "groupchat" {
		c.lock.Lock()
		c.markable[conversation] = event["id"].(string)
		c.lock.Unlock()
	}
	if archive != "" && m.Type != "groupchat" && delay == nil {
		c.l.store("archive", archive)
	}
	if m.Type == "groupchat" {
		c.seen(bare, event["created"].(int64))
	}
	return events
}

// The names rooms gave an account when asked, which neither form of
// invitation carries: how many rooms are asked at once, how long each may
// take, how long a name is kept and how many are.
var (
	xmpp_naming         = make(chan struct{}, 4)
	xmpp_naming_timeout = 5 * time.Second
)

const (
	xmpp_names_kept    = int64(3600)
	xmpp_names_maximum = 1000
)

// An xmpp_asked is a room's name as asked of it for an account, "" while the
// question is out or where it gave none.
type xmpp_asked struct {
	name  string
	asked int64
}

var (
	xmpp_names      = map[string]xmpp_asked{}
	xmpp_names_lock sync.Mutex
)

// invitations_name names each invitation to a room among an account's events
// by the name the room gave when last asked; the rest keep the local part of
// the room's address they came with. Nothing is asked here: the events are
// delivered in order, and a room's address is the inviter's choice, so its
// server's answer is never waited for. It answers the rooms to ask, for
// invitations_rename once the events are delivered.
func invitations_name(account string, events []map[string]any) []jid.JID {
	var ask []jid.JID
	xmpp_names_lock.Lock()
	defer xmpp_names_lock.Unlock()
	for _, event := range events {
		conversation, _ := event["conversation"].(string)
		if event["kind"] != "invite" || !strings.HasPrefix(conversation, "xmpp:") {
			continue
		}
		room, err := jid.Parse(strings.TrimPrefix(conversation, "xmpp:"))
		if err != nil {
			continue
		}
		key := account + "|" + room.Bare().String()
		if kept, found := xmpp_names[key]; found && kept.asked > now()-xmpp_names_kept {
			if kept.name != "" {
				event["name"] = kept.name
			}
			continue
		}
		if len(xmpp_names) >= xmpp_names_maximum {
			for other, kept := range xmpp_names {
				if kept.asked <= now()-xmpp_names_kept {
					delete(xmpp_names, other)
				}
			}
			if len(xmpp_names) >= xmpp_names_maximum {
				continue
			}
		}
		xmpp_names[key] = xmpp_asked{asked: now()}
		ask = append(ask, room.Bare())
	}
	return ask
}

// invitations_rename asks rooms their names for an account, a few at a time
// and away from the delivery of its events, and tells the apps of each that
// names itself other than by the local part of its address its invitation
// went with: {kind: named, conversation, name}. A room not asked for want of
// room to ask it keeps its local part.
func invitations_rename(account string, rooms []jid.JID, named func(ctx context.Context, room jid.JID) string, tell func(events []map[string]any)) {
	for _, room := range rooms {
		key := account + "|" + room.String()
		select {
		case xmpp_naming <- struct{}{}:
		default:
			xmpp_names_lock.Lock()
			delete(xmpp_names, key)
			xmpp_names_lock.Unlock()
			continue
		}
		// Guarded: a room whose asking panics is forgotten, to be asked again.
		xmpp_running.Go(func() {
			defer func() { <-xmpp_naming }()
			forget := func() {
				xmpp_names_lock.Lock()
				delete(xmpp_names, key)
				xmpp_names_lock.Unlock()
			}
			guard("XMPP room name", forget, func() {
				ctx, cancel := context.WithTimeout(context.Background(), xmpp_naming_timeout)
				defer cancel()
				name := strings.TrimSpace(named(ctx, room))
				xmpp_names_lock.Lock()
				if _, found := xmpp_names[key]; found {
					xmpp_names[key] = xmpp_asked{name: name, asked: now()}
				}
				xmpp_names_lock.Unlock()
				if name != "" && name != room.Localpart() {
					tell([]map[string]any{{"kind": "named", "conversation": "xmpp:" + room.String(), "name": name}})
				}
			})
		})
	}
}

// xmpp_stamped is when a message was sent, as a delay entitled to say so
// stamps it, never later than now; 0 where there is none. A delay given
// apart from the message is its forwarder's - the account's own server
// copying it, or its archive giving it back - which the caller vouches for.
// The message's own is taken only from a room for the room's message, its
// stamp the room's or its service's, and for a message between people from
// the account's own server or archive: any other sender's stamp would place
// its message anywhere in the conversation.
func xmpp_stamped(m *xmpp_message, delay *xmpp_delay, from jid.JID) int64 {
	if delay == nil {
		return 0
	}
	if delay == m.Delay {
		by, err := jid.Parse(delay.From)
		if err != nil || delay.From == "" {
			return 0
		}
		party := from.Bare()
		if m.Type != "groupchat" {
			party, err = jid.Parse(m.To)
			if err != nil {
				return 0
			}
			party = party.Bare()
		}
		if !by.Equal(party) && (by.Localpart() != "" || by.Resourcepart() != "" || by.Domainpart() != party.Domainpart()) {
			return 0
		}
	}
	stamp, err := time.Parse(time.RFC3339, delay.Stamp)
	if err != nil {
		return 0
	}
	return min(stamp.Unix(), now())
}

// xmpp_events turns a message into the conversation events it carries, once
// its conversation, its sender and the name they go by are known, whether it
// was the account's own and the id an archive gave it: receipts, typing, a
// reaction, a withdrawal, a correction, an invitation to a room, or the
// message itself, which comes last. A reaction, a withdrawal and a
// correction say whether the account's device read them encrypted, since a
// change to an encrypted message is the encrypted sender's only where it is
// encrypted too; and a withdrawal whether it is the room's moderation, its
// own word from its own address (XEP-0425), which alone withdraws another's
// message.
func xmpp_events(m *xmpp_message, delay *xmpp_delay, from jid.JID, conversation string, sender string, name string, archive string, own bool) []map[string]any {
	created := now()
	if stamp := xmpp_stamped(m, delay, from); stamp > 0 {
		created = stamp
	}
	id := m.identifier(archive)
	var events []map[string]any
	if !own {
		for _, receipt := range []struct {
			ref       *xmpp_reference
			displayed bool
		}{{m.Received, false}, {m.Marked, false}, {m.Displayed, true}, {m.Acknowledged, true}} {
			if receipt.ref != nil && receipt.ref.ID != "" {
				events = append(events, map[string]any{"kind": "receipt", "conversation": conversation, "from": sender, "id": receipt.ref.ID, "displayed": receipt.displayed})
			}
		}
		if delay == nil {
			switch {
			case m.Composing != nil:
				events = append(events, map[string]any{"kind": "typing", "conversation": conversation, "from": sender, "typing": true})
			case m.Paused != nil || m.Active != nil || m.Inactive != nil || m.Gone != nil:
				events = append(events, map[string]any{"kind": "typing", "conversation": conversation, "from": sender, "typing": false})
			}
		}
	}
	retracted, moderated := "", false
	if m.Retract != nil {
		retracted, moderated = m.Retract.ID, m.Retract.Moderated != nil
	} else if m.Fasten != nil && (m.Fasten.Retract != nil || (m.Fasten.Moderated != nil && m.Fasten.Moderated.Retract != nil)) {
		retracted, moderated = m.Fasten.ID, m.Fasten.Moderated != nil && m.Fasten.Moderated.Retract != nil
	}
	moderated = moderated && m.Type == "groupchat" && from.Resourcepart() == ""
	sealed := m.opened != nil
	switch {
	case m.Reactions != nil && m.Reactions.ID != "":
		// A person's reactions to a message come whole (XEP-0444): the first
		// is the one kept, none withdrawing theirs.
		reaction := ""
		for _, r := range m.Reactions.Items {
			if r = strings.TrimSpace(r); r != "" {
				reaction = r
				break
			}
		}
		return append(events, map[string]any{"kind": "reaction", "conversation": conversation, "from": sender, "id": m.Reactions.ID, "reaction": reaction, "event": xmpp_reaction_prefix + m.Reactions.ID, "own": own, "encrypted": sealed})
	case retracted != "":
		return append(events, map[string]any{"kind": "delete", "conversation": conversation, "from": sender, "id": retracted, "own": own, "encrypted": sealed, "moderated": moderated})
	case m.transport:
		// Only keys, completing a session of the account's device.
		return events
	case m.Replace != nil && m.Replace.ID != "":
		if m.encrypted() && m.opened == nil {
			return events
		}
		return append(events, map[string]any{"kind": "edit", "conversation": conversation, "from": sender, "id": m.Replace.ID, "body": m.text(), "own": own, "encrypted": sealed})
	case m.Invitation != nil && m.Invitation.Invite != nil && !own:
		inviter, _ := jid.Parse(m.Invitation.Invite.From)
		return append(events, map[string]any{"kind": "invite", "conversation": "xmpp:" + from.Bare().String(), "from": "xmpp:" + inviter.Bare().String(), "name": from.Localpart()})
	case m.Conference != nil && m.Conference.JID != "" && !own:
		target, err := jid.Parse(m.Conference.JID)
		if err != nil {
			return events
		}
		return append(events, map[string]any{"kind": "invite", "conversation": "xmpp:" + target.Bare().String(), "from": sender, "name": target.Localpart()})
	}
	body := m.text()
	var files []any
	for _, link := range m.Links {
		address := strings.TrimSpace(link.URL)
		if !strings.HasPrefix(address, "https://") && !strings.HasPrefix(address, "http://") {
			continue
		}
		files = append(files, map[string]any{"url": address, "name": xmpp_file_name(address)})
		if body == address {
			body = ""
		}
	}
	// An encrypted message's body is what the account's device read of it,
	// none where it could not.
	encrypted := m.encrypted()
	if encrypted && m.opened == nil {
		body = ""
	}
	if body == "" && len(files) == 0 && !encrypted {
		return events
	}
	event := map[string]any{"kind": "message", "conversation": conversation, "room": m.Type == "groupchat", "from": sender, "name": name, "id": id, "archive": archive, "body": body, "created": created, "own": own, "encrypted": encrypted}
	// One encrypted for other devices only can never be read by the
	// account's: "before" where it was sent before the device was made,
	// which the history of every account newly added has.
	if encrypted && m.opened == nil && m.made > 0 {
		event["unreadable"] = "excluded"
		if created < m.made {
			event["unreadable"] = "before"
		}
	}
	// One the user's word on the sending device refused: "distrusted", or
	// "changed" where the device presented an identity other than the one
	// the user decided on.
	if encrypted && m.opened == nil && m.refused != "" {
		event["unreadable"] = m.refused
	}
	if len(files) > 0 {
		event["files"] = files
	}
	if m.Reply != nil && m.Reply.ID != "" {
		event["reply"] = m.Reply.ID
	}
	return append(events, event)
}

// xmpp_file_name is the name a shared file's address ends in.
func xmpp_file_name(address string) string {
	name := address
	if i := strings.LastIndexByte(name, '/'); i >= 0 {
		name = name[i+1:]
	}
	if i := strings.IndexAny(name, "?#"); i >= 0 {
		name = name[:i]
	}
	if decoded, err := url.PathUnescape(name); err == nil {
		name = decoded
	}
	if name == "" || !utf8.ValidString(name) {
		return "file"
	}
	return name
}

// presence reads a presence: someone's own, or a room's word on who is in it
// and whether a join worked.
func (c *xmpp_client) presence(p *xmpp_presence) {
	from, err := jid.Parse(p.From)
	if err != nil || from.Bare().Equal(c.address) {
		return
	}
	bare := from.Bare().String()
	c.lock.Lock()
	nick, room := c.rooms[bare]
	waiting := c.joins[bare]
	left, departed := c.left[bare]
	c.lock.Unlock()
	// What a room left or given up says after - the answer to a join that
	// timed out, its word on the leave - is the room's, not a contact's. A
	// late answer that the account is in the room is told the account goes.
	if !room && waiting == nil && departed && now()-left.at < xmpp_left_seconds {
		if p.Type == "" && p.codes()["110"] {
			c.vacate(from)
		}
		return
	}
	if room || waiting != nil {
		self := false
		if p.User != nil {
			for _, s := range p.User.Statuses {
				if s.Code == "110" {
					self = true
				}
			}
		}
		if from.Resourcepart() == nick {
			self = true
		}
		switch {
		case p.Type == "error" && waiting != nil:
			var names []xml.Name
			if p.Error != nil {
				names = p.Error.Names
			}
			condition, _ := xmpp_conditions(names)
			c.joined(bare, xmpp_denial{condition})
		case self && p.Type == "unavailable":
			// The room's word that the account is gone. Put out - a kick, a
			// ban, its membership taken, the room become for members or
			// destroyed - for good, or for now by its service going down or
			// failing: a join of a room the session was not in is refused,
			// and a room it was in - joined, or under another nick as a
			// join waits - is taken from it (oust), refusing that join.
			// Its answer to an unavailable the session sent before the join
			// began - a leave, or a late answer told the account goes
			// (vacate) - and a nick changed (303) put the account out of
			// nothing: a join waits for its own answer; a join changing the
			// nick, told of the change from its prior nick to its own, has
			// it, the change made; and a room joined takes the new nick
			// (renamed).
			condition := p.ejection()
			moved := p.codes()["303"] && p.item() != nil && p.item().Nick != ""
			switch {
			case condition == "" && moved && waiting != nil && waiting.prior != "" && from.Resourcepart() == waiting.prior && p.item().Nick == waiting.nick:
				c.joined(bare, nil)
			case condition == "" && moved && waiting == nil:
				c.renamed(bare, from.Resourcepart(), p.item().Nick)
			case condition == "":
			case waiting != nil && waiting.prior == "":
				c.joined(bare, xmpp_denial{condition})
			default:
				c.oust(bare, condition)
			}
		case self && waiting != nil:
			c.joined(bare, nil)
		case !self && from.Resourcepart() != "" && p.Type != "error":
			event := map[string]any{"kind": "member", "conversation": "xmpp:" + bare, "id": "xmpp:" + from.String(), "name": from.Resourcepart(), "left": p.Type == "unavailable"}
			address := ""
			if item := p.item(); item != nil {
				event["role"], event["affiliation"] = item.Role, item.Affiliation
				address = item.JID
			}
			// Who is in the room, by the address it shows, which OMEMO
			// encrypts to.
			omemo_occupant(c.l.id, bare, from.Resourcepart(), address, p.Type == "unavailable")
			c.emit([]map[string]any{event})
		}
		return
	}
	if p.Type != "" && p.Type != "unavailable" {
		return
	}
	status := "online"
	switch {
	case p.Type == "unavailable":
		status = "offline"
	case p.Show == "away" || p.Show == "xa":
		status = "away"
	case p.Show == "dnd":
		status = "busy"
	}
	c.emit([]map[string]any{{"kind": "presence", "from": "xmpp:" + bare, "status": status, "message": p.Status}})
}

// An xmpp_attempt is a linked session's join of a room waiting for the
// room's answer: the nick it asked for, and the answer once it comes, done
// closing then. A join of the room begun meanwhile waits for this one's
// answer (join). It is settled once, by whatever takes it from the session's
// joins; abandoned where it ended for a reason of its own (unjoin) rather
// than the room's answer.
type xmpp_attempt struct {
	nick      string
	done      chan struct{}
	err       error
	abandoned bool
	// sent says whether its presence has gone, set and read with order held
	// (join, announce).
	sent bool
	// prior is the nick the session was in the room under as the join
	// began, which the join asks to change, or "" for a room it was not in.
	prior string
}

// settle gives a join its answer.
func (j *xmpp_attempt) settle(err error) {
	j.err = err
	close(j.done)
}

// joined settles a join waiting for the room's answer. A refusal takes the
// room from the session with it, at once and in the order the room's
// stanzas came, so a join of the room begun after keeps what it set; and
// departs it (depart), so what the room says after is set aside, and the
// word queued before that the room is the account's - a leave's, which the
// join's beginning forgot, above all - is not told (current). A refused
// change of the nick of a room the session is in leaves it there under its
// prior nick, as the room does.
func (c *xmpp_client) joined(room string, err error) {
	c.lock.Lock()
	j := c.joins[room]
	delete(c.joins, room)
	if j != nil && err != nil {
		c.undo(room, j)
	}
	c.lock.Unlock()
	if j != nil {
		j.settle(err)
	}
}

// unjoin gives up a join of a room that waits still, for a reason of its
// own - its presence not sent, no answer in time, its session ending: the
// room goes from the session, or stays under its prior nick where the join
// asked to change it, taken not to have changed, as the room most likely
// has it still; and the join is settled with the reason, for the joins
// waiting for it too. One the room answered meanwhile keeps its answer.
// Answers the join's answer.
func (c *xmpp_client) unjoin(room string, j *xmpp_attempt, err error) error {
	c.lock.Lock()
	waiting := c.joins[room] == j
	if waiting {
		delete(c.joins, room)
		c.undo(room, j)
	}
	c.lock.Unlock()
	if waiting {
		j.abandoned = true
		j.settle(err)
	}
	<-j.done
	return j.err
}

// undo takes back what a join that ended with no room joined set: the room
// goes from the session, departed; or, for a join asking to change the nick
// of a room the session is in, the room stays under its prior nick, with no
// departure, the session in it still. Called with c.lock held.
func (c *xmpp_client) undo(room string, j *xmpp_attempt) {
	if j.prior != "" {
		c.rooms[room] = j.prior
		return
	}
	delete(c.rooms, room)
	c.depart(room)
}

// vacate tells a room the session left or gave up joining, which says after
// that the account is in it - the answer to a join that timed out or whose
// caller went - that the account goes, so the server does not keep it there
// unseen, telling the session of the room's people for ever after. It goes
// with order held, and only while the room is departed still, so it cannot
// follow the presence of a join of the room begun since (join).
func (c *xmpp_client) vacate(occupant jid.JID) {
	room := occupant.Bare().String()
	xmpp_vacating(room)
	c.order.Lock()
	defer c.order.Unlock()
	c.lock.Lock()
	_, present := c.rooms[room]
	waiting := c.joins[room]
	_, departed := c.left[room]
	c.lock.Unlock()
	if present || waiting != nil || !departed {
		return
	}
	c.send(context.Background(), `<presence xmlns="jabber:client" type="unavailable" to="`+xmpp_escape(occupant.String())+`"/>`)
}

// xmpp_vacating runs as vacate is about to wait for order; tests hold one
// there.
var xmpp_vacating = func(room string) {}

// oust takes a room the session is in from it as the room puts the account
// out, under the condition given (ejection): a room joined, with no join of
// it under way, or one whose join changing its nick (with a prior nick)
// waits, which the room's word refuses - whether the join waited as the
// word was read or began as it waited for order. The room is departed. Put
// out for good - a kick, a ban, its membership taken, the room become for
// members or destroyed - it is no longer kept, nor tried again by the
// passes over the rooms the account keeps (dropped), and the app is told
// the account left it; its bookmark, which the account's clients join by,
// is held to be withdrawn, in the account's data, until the account's
// server has answered the withdrawal (withdraw), so a session ending first
// leaves it to the next sign-in. Put out for now - its service going down
// or failing - it stays kept and bookmarked, and is tried again as the
// sign-in pass tries a room not joined for a passing reason (rejoin), a
// pass running from now so that a leave meanwhile stands (dropped), and
// from a step of the waits further on for a room put out again within the
// longest of them (outages). It goes with order held, as a leave does
// (room_leave), and only while the session is in the room still. The
// withdrawal and the trying again are the session's work (working), away
// from the reader, which a request's answer comes through.
func (c *xmpp_client) oust(room string, condition string) {
	good := !xmpp_passing(xmpp_denial{condition})
	xmpp_ousting(room)
	var j *xmpp_attempt
	out, step := false, 0
	c.ordered(func() {
		c.lock.Lock()
		_, present := c.rooms[room]
		j = c.joins[room]
		out = present && (j == nil || j.prior != "")
		if out {
			delete(c.rooms, room)
			delete(c.joins, room)
			c.depart(room)
			switch {
			case good:
				if c.dropped != nil {
					c.dropped[room] = true
				}
				delete(c.outages, room)
			default:
				if c.dropped == nil {
					c.dropped = map[string]bool{}
				}
				delete(c.dropped, room)
				c.passes++
				if c.outages == nil {
					c.outages = map[string]xmpp_outage{}
				}
				// Put out again having been in the room again for less than
				// the longest wait - the time since the last, less the wait it
				// began with - it begins a step further on.
				o := c.outages[room]
				if !o.at.IsZero() && time.Since(o.at)-xmpp_retry(o.step) < xmpp_retry(len(xmpp_retries)) {
					o.step++
				} else {
					o.step = 0
				}
				o.at = time.Now()
				c.outages[room] = o
				step = o.step
			}
		}
		c.lock.Unlock()
		if out && good {
			c.unkeep(room)
			c.withdrawal(room, true)
		}
	})
	if !out {
		return
	}
	if j != nil {
		j.settle(xmpp_denial{condition})
	}
	work := func(ctx context.Context) { c.rejoin(ctx, map[string]bool{room: true}, step) }
	if good {
		c.emit([]map[string]any{{"kind": "room", "conversation": "xmpp:" + room, "left": true}})
		work = func(ctx context.Context) { c.withdraw(ctx, room) }
	}
	select {
	case c.work <- work:
	case <-c.done:
	}
}

// xmpp_ousting runs as oust is about to wait for order; tests hold one
// there.
var xmpp_ousting = func(room string) {}

// xmpp_withdrawing runs as a withdrawal held is about to be asked of the
// account's server (withdraw); tests hold one there.
var xmpp_withdrawing = func(room string) {}

// xmpp_withdrawals reads the rooms whose bookmarks an account's data holds to
// be withdrawn, a copy to change: rooms the account was put out of for good
// (oust) whose withdrawal the account's server has not yet answered.
func xmpp_withdrawals(l *linked) map[string]bool {
	out := map[string]bool{}
	json.Unmarshal([]byte(json_encode(l.value("withdrawals"))), &out)
	if out == nil {
		out = map[string]bool{}
	}
	return out
}

// withdrawal holds a room's bookmark to be withdrawn, or no longer. Called
// with order held, as every change to the rooms kept is (keep).
func (c *xmpp_client) withdrawal(room string, pending bool) {
	rooms := xmpp_withdrawals(c.l)
	if rooms[room] == pending {
		return
	}
	if pending {
		rooms[room] = true
	} else {
		delete(rooms, room)
	}
	if len(rooms) == 0 {
		c.l.store("withdrawals", nil)
		return
	}
	c.l.store("withdrawals", rooms)
}

// withdraw withdraws the bookmark of a room held to be withdrawn, which then
// no longer is once the account's server has answered; one not answered
// stays held, for the next sign-in (rejoin). A room the user has joined and
// kept again meanwhile is not withdrawn, and one they joined and kept as the
// withdrawal went is bookmarked again, its bookmark perhaps gone after its
// own (bookmark).
func (c *xmpp_client) withdraw(ctx context.Context, room string) {
	pending := false
	c.ordered(func() { pending = xmpp_withdrawals(c.l)[room] })
	if !pending {
		return
	}
	xmpp_withdrawing(room)
	if err := c.unbookmark(ctx, room); err != nil {
		debug("XMPP account %s: bookmark of room %s not withdrawn: %v", c.l.id, room, err)
		return
	}
	var entry map[string]any
	c.ordered(func() {
		entry = xmpp_rooms(c.l)[room]
		if entry == nil {
			c.withdrawal(room, false)
		}
	})
	if entry != nil {
		name, _ := entry["name"].(string)
		nick, _ := entry["nick"].(string)
		c.bookmark(ctx, room, name, nick)
	}
}

// renamed follows the session's nick in a room it is in changing, as the
// room's word on the old nick going says (XEP-0045 7.6): the late answer to
// a join under another nick given up (unjoin), or the room's own doing. The
// new nick is held and kept, with order held (keep).
func (c *xmpp_client) renamed(room string, old string, nick string) {
	c.order.Lock()
	defer c.order.Unlock()
	c.lock.Lock()
	held := c.rooms[room] == old && c.joins[room] == nil
	if held {
		c.rooms[room] = nick
	}
	c.lock.Unlock()
	if !held {
		return
	}
	rooms := xmpp_rooms(c.l)
	if entry := rooms[room]; entry != nil {
		entry["nick"] = nick
		c.l.store("rooms", rooms)
	}
}

// === Presence ===

// xmpp_show is how an XMPP account shows a status of Mochi's. Offline is
// extended away, since a session that said it was unavailable would be sent
// nothing.
func xmpp_show(status string) string {
	switch status {
	case "away":
		return "away"
	case "busy":
		return "dnd"
	case "offline":
		return "xa"
	}
	return ""
}

// announce sends the user's presence as the account shows it, to the server
// and to every room joined: at the start, and after whenever what it shows
// changes.
func (c *xmpp_client) announce(ctx context.Context, start bool) error {
	status, message := linked_presence(c.l)
	c.lock.Lock()
	unchanged := c.shown == status+"\n"+message
	c.shown = status + "\n" + message
	c.lock.Unlock()
	if unchanged && !start {
		return nil
	}
	inner := ""
	if show := xmpp_show(status); show != "" {
		inner += `<show>` + show + `</show>`
	}
	if message != "" {
		inner += `<status>` + xmpp_escape(message) + `</status>`
	}
	inner += `<c xmlns="http://jabber.org/protocol/caps" hash="sha-1" node="` + xmpp_node + `" ver="` + xmpp_caps() + `"/>`
	if err := c.send(ctx, `<presence xmlns="jabber:client">`+inner+`</presence>`); err != nil {
		return err
	}
	c.lock.Lock()
	rooms := maps_copy(c.rooms)
	c.lock.Unlock()
	for room := range rooms {
		// Each goes with order held, and only to a room the session is in
		// still, so a leave meanwhile is not followed by a presence the room
		// would take for a join (room_leave); nor to one whose join's presence
		// has not gone yet, which the room would take for the join, and which
		// shows the user's presence as it is as it goes (join).
		xmpp_announcing(room)
		c.ordered(func() {
			c.lock.Lock()
			nick, present := c.rooms[room]
			j := c.joins[room]
			c.lock.Unlock()
			if present && (j == nil || j.sent) {
				c.send(ctx, `<presence xmlns="jabber:client" to="`+xmpp_escape(room+"/"+nick)+`">`+inner+`</presence>`)
			}
		})
	}
	return nil
}

// xmpp_announcing runs as announce is about to send the user's presence to a
// room joined; tests hold one there.
var xmpp_announcing = func(room string) {}

// maps_copy copies a map of strings.
func maps_copy(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// === The archive ===

// archive reads one page of the account's archive: after a position, or the
// latest page. It answers the events, the position of the last result and
// whether the archive has no more.
func (c *xmpp_client) archive(ctx context.Context, after string, maximum int) ([]map[string]any, string, bool, error) {
	id := uid()
	c.lock.Lock()
	q := &xmpp_query{}
	c.queries[id] = q
	c.lock.Unlock()
	defer func() {
		c.lock.Lock()
		delete(c.queries, id)
		c.lock.Unlock()
	}()
	page := `<before/>`
	if after != "" {
		page = `<after>` + xmpp_escape(after) + `</after>`
	}
	var answer struct {
		xmpp_head
		Fin struct {
			Complete string `xml:"complete,attr"`
			Set      struct {
				Last string `xml:"last"`
			} `xml:"http://jabber.org/protocol/rsm set"`
		} `xml:"urn:xmpp:mam:2 fin"`
	}
	request := `<iq xmlns="jabber:client" type="set"><query xmlns="urn:xmpp:mam:2" queryid="` + id + `"><x xmlns="jabber:x:data" type="submit"><field var="FORM_TYPE" type="hidden"><value>urn:xmpp:mam:2</value></field></x><set xmlns="http://jabber.org/protocol/rsm"><max>` + strconv.Itoa(maximum) + `</max>` + page + `</set></query></iq>`
	if err := c.query(ctx, request, &answer); err != nil {
		return nil, "", false, err
	}
	c.lock.Lock()
	events := q.events
	c.lock.Unlock()
	return events, answer.Fin.Set.Last, answer.Fin.Complete == "true", nil
}

// catchup reads from the account's archive what arrived since the session
// last ran, page by page; on the first run, the latest messages, so that the
// conversations the account already has appear.
func (c *xmpp_client) catchup(ctx context.Context) {
	position := c.l.get("archive")
	if position == "" {
		events, last, _, err := c.archive(ctx, "", xmpp_archive_first)
		if err != nil {
			debug("XMPP account %s: archive not read: %v", c.l.id, err)
			return
		}
		c.emit(events)
		if last != "" {
			c.l.store("archive", last)
		}
		return
	}
	for range xmpp_archive_pages {
		events, last, complete, err := c.archive(ctx, position, xmpp_archive_page)
		if err != nil {
			debug("XMPP account %s: archive not read: %v", c.l.id, err)
			return
		}
		c.emit(events)
		if last == "" || last == position {
			return
		}
		position = last
		c.l.store("archive", position)
		if complete {
			return
		}
	}
}

// === Rooms ===

// An xmpp_bookmark is a room the account keeps (XEP-0402).
type xmpp_bookmark struct {
	Room     string
	Name     string
	Nick     string
	Autojoin bool
}

// bookmarks reads the rooms the account keeps.
func (c *xmpp_client) bookmarks(ctx context.Context) []xmpp_bookmark {
	var answer struct {
		xmpp_head
		Items []struct {
			ID         string `xml:"id,attr"`
			Conference struct {
				Name     string `xml:"name,attr"`
				Autojoin string `xml:"autojoin,attr"`
				Nick     string `xml:"nick"`
			} `xml:"urn:xmpp:bookmarks:1 conference"`
		} `xml:"http://jabber.org/protocol/pubsub pubsub>items>item"`
	}
	if err := c.query(ctx, `<iq xmlns="jabber:client" type="get"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:bookmarks:1"/></pubsub></iq>`, &answer); err != nil {
		return nil
	}
	var out []xmpp_bookmark
	for _, item := range answer.Items {
		room, err := jid.Parse(item.ID)
		if err != nil || room.Localpart() == "" {
			continue
		}
		out = append(out, xmpp_bookmark{Room: room.Bare().String(), Name: item.Conference.Name, Nick: item.Conference.Nick, Autojoin: item.Conference.Autojoin == "true" || item.Conference.Autojoin == "1"})
	}
	return out
}

// xmpp_bookmarking runs as a room joined is about to be bookmarked; tests
// hold one there.
var xmpp_bookmarking = func(room string) {}

// bookmark keeps a room the session has joined and kept for the account's
// clients to join, and withdraws it again where the room is no longer kept:
// the withdrawal of a leave (room_leave) or of the room putting the account
// out for good (oust) may have gone before the bookmark did. One let go of
// after it is seen kept withdraws it after the bookmark has gone. A room
// put out for now, out of the session but kept, keeps its bookmark.
func (c *xmpp_client) bookmark(ctx context.Context, room string, name string, nick string) {
	xmpp_bookmarking(room)
	defer func() {
		if _, kept := xmpp_rooms(c.l)[room]; !kept {
			c.unbookmark(ctx, room)
		}
	}()
	options := `<publish-options><x xmlns="jabber:x:data" type="submit"><field var="FORM_TYPE" type="hidden"><value>http://jabber.org/protocol/pubsub#publish-options</value></field><field var="pubsub#persist_items"><value>true</value></field><field var="pubsub#max_items"><value>max</value></field><field var="pubsub#send_last_published_item"><value>never</value></field><field var="pubsub#access_model"><value>whitelist</value></field></x></publish-options>`
	item := `<item id="` + xmpp_escape(room) + `"><conference xmlns="urn:xmpp:bookmarks:1" name="` + xmpp_escape(name) + `" autojoin="true"><nick>` + xmpp_escape(nick) + `</nick></conference></item>`
	if err := c.query(ctx, `<iq xmlns="jabber:client" type="set"><pubsub xmlns="http://jabber.org/protocol/pubsub"><publish node="urn:xmpp:bookmarks:1">`+item+`</publish>`+options+`</pubsub></iq>`, &xmpp_head{}); err != nil {
		debug("XMPP account %s: room %s not bookmarked: %v", c.l.id, room, err)
	}
}

// unbookmark stops keeping a room, answering whether the account's server
// did.
func (c *xmpp_client) unbookmark(ctx context.Context, room string) error {
	return c.query(ctx, `<iq xmlns="jabber:client" type="set"><pubsub xmlns="http://jabber.org/protocol/pubsub"><retract node="urn:xmpp:bookmarks:1" notify="true"><item id="`+xmpp_escape(room)+`"/></retract></pubsub></iq>`, &xmpp_head{})
}

// xmpp_rooms reads the rooms an account's data keeps, a copy to change: each
// room's nick, its name and when its last message came.
func xmpp_rooms(l *linked) map[string]map[string]any {
	out := map[string]map[string]any{}
	json.Unmarshal([]byte(json_encode(l.value("rooms"))), &out)
	if out == nil {
		out = map[string]map[string]any{}
	}
	return out
}

// seen keeps when a room's latest message came, from which the next join
// asks for history: a live message's time is when it came, a message of the
// room's history the time the room stamped it with (xmpp_events), never
// later than now. One kept from the future is no time at all. It goes with
// order held, as every change to the rooms kept does (keep), so a room let
// go of meanwhile is kept no more and changes nothing.
func (c *xmpp_client) seen(room string, created int64) {
	c.order.Lock()
	defer c.order.Unlock()
	rooms := xmpp_rooms(c.l)
	entry := rooms[room]
	if entry == nil {
		return
	}
	created = min(created, now())
	if kept := as_int64(entry["seen"]); kept >= created && kept <= now() {
		return
	}
	entry["seen"] = created
	xmpp_rooms_writing(room)
	c.l.store("rooms", rooms)
}

// xmpp_rooms_writing runs as a change to the rooms kept, having read them,
// is about to write them back (seen, keep); tests hold one there.
var xmpp_rooms_writing = func(room string) {}

// rejoin joins the rooms the account keeps, and those it has bookmarked to
// join, at sign-in, trying again those not joined for a passing reason - a
// room on a server that has just started refuses whoever reaches it first -
// for as long as the session runs; or, given rooms the session was put out
// of for now (oust), tries those again in the same way, after the wait of
// the step given (xmpp_retry). A room the user leaves meanwhile is neither
// joined nor tried again (dropped). It is a pass, counted as running from
// its start (passes). At sign-in the bookmarks held to be withdrawn are
// withdrawn first (withdraw), and none of those rooms is joined.
func (c *xmpp_client) rejoin(ctx context.Context, failed map[string]bool, step int) {
	defer func() {
		c.lock.Lock()
		c.passes--
		if c.passes == 0 {
			c.dropped = nil
		}
		c.lock.Unlock()
	}()
	if failed == nil {
		for room := range xmpp_withdrawals(c.l) {
			c.withdraw(ctx, room)
		}
		failed = c.enter(ctx, nil)
	}
	for n := step; len(failed) > 0; n++ {
		select {
		case <-ctx.Done():
			return
		case <-time.After(xmpp_retry(n)):
		}
		failed = c.enter(ctx, failed)
	}
}

// working does what follows the session being put out of a room (oust) -
// its bookmark withdrawn, or the room tried again - each away from the
// reader and the rest, for as long as the stream is read: the session's
// context can end well before then, and the reader, which puts the work, is
// not held up waiting for room in the queue. What comes once the context
// has ended runs with it ended, which ends it at once; what is still queued
// as the session ends (done) is done too. A room left untried, or a
// withdrawal unanswered, is the next sign-in's (rejoin). Each ends before
// the session does.
func (c *xmpp_client) working(ctx context.Context) {
	var running sync.WaitGroup
	defer running.Wait()
	run := func(f func(context.Context)) {
		running.Go(func() {
			guard("XMPP room work", nil, func() { f(ctx) })
		})
	}
	for {
		select {
		case f := <-c.work:
			run(f)
		case <-c.done:
			for {
				select {
				case f := <-c.work:
					run(f)
				default:
					return
				}
			}
		}
	}
}

// xmpp_entering runs as a session's entering of a room begins, before its
// join (enter); tests hold one there.
var xmpp_entering = func(room string) {}

// enter joins the rooms the account keeps or has bookmarked to join, or those
// of them given, answering those not joined for a passing reason. A room the
// session is in already - the user joined it meanwhile - is left as it is,
// and one the user is joining is answered as that join is, which the join
// itself judges (again), so a join begun elsewhere between the judging and
// the joining cannot be joined twice, nor a passing refusal of it go untried.
// One the user has left since the session began is passed over, neither
// kept again nor tried again (dropped).
func (c *xmpp_client) enter(ctx context.Context, only map[string]bool) map[string]bool {
	kept := xmpp_rooms(c.l)
	names := map[string]string{}
	nicks := map[string]string{}
	for _, b := range c.bookmarks(ctx) {
		if b.Autojoin {
			names[b.Room], nicks[b.Room] = b.Name, b.Nick
		}
	}
	for room, entry := range kept {
		if _, found := nicks[room]; !found {
			name, _ := entry["name"].(string)
			names[room], nicks[room] = name, ""
		}
	}
	// A room put out of for good whose bookmark is not yet withdrawn (oust)
	// is not joined by it.
	// A room put out of for good whose bookmark is not yet withdrawn (oust)
	// is not joined by it.
	for room := range xmpp_withdrawals(c.l) {
		delete(nicks, room)
	}
	failed := map[string]bool{}
	for room, nick := range nicks {
		if only != nil && !only[room] {
			continue
		}
		xmpp_entering(room)
		// The nick the room was last joined under goes first, then the name
		// it was taken from (xmpp_nicks).
		var since int64
		last := ""
		if entry := kept[room]; entry != nil {
			since = as_int64(entry["seen"])
			last, _ = entry["nick"].(string)
		}
		nick, err := c.seat(ctx, room, xmpp_nicks(last, c.address.Localpart(), nick), since, true)
		if errors.Is(err, xmpp_present) || errors.Is(err, xmpp_unwanted) {
			continue
		}
		if err != nil {
			debug("XMPP account %s: room %s not joined: %v", c.l.id, room, err)
			// A join the user's leave gave up is not tried again.
			c.lock.Lock()
			dropped := c.dropped[room]
			c.lock.Unlock()
			if xmpp_passing(err) && ctx.Err() == nil && !dropped {
				failed[room] = true
			}
			continue
		}
		name := names[room]
		if name == "" {
			name = c.room_name(ctx, room)
		}
		// A room the user left, or the room put the account out of, as its
		// join was answered is neither kept again nor told of: the keeping
		// goes with order held, as the leave's going does (room_leave), and
		// the telling carries the session's sequence as it was decided on,
		// so a leave after sets it aside however long it waits in the queue
		// (current).
		var sequence int64
		kept := false
		c.ordered(func() {
			c.lock.Lock()
			dropped := c.dropped[room]
			c.sequence++
			sequence = c.sequence
			c.lock.Unlock()
			kept = !dropped && c.keep(room, nick, name)
		})
		if !kept {
			continue
		}
		c.post([]map[string]any{{"kind": "room", "conversation": "xmpp:" + room, "room": true, "name": name}}, sequence)
	}
	return failed
}

// keep records a room joined in the account's data, and answers whether it
// did: only for a room the session is in still, which a leave meanwhile has
// let go of (room_leave). Called with order held, as every change to the
// rooms kept is (seen, unkeep), so none writes back what another has just
// changed: a room a leave has just let go of, above all.
func (c *xmpp_client) keep(room string, nick string, name string) bool {
	c.lock.Lock()
	_, present := c.rooms[room]
	c.lock.Unlock()
	if !present {
		return false
	}
	rooms := xmpp_rooms(c.l)
	entry := rooms[room]
	if entry == nil {
		entry = map[string]any{}
		rooms[room] = entry
	}
	entry["nick"] = nick
	if name != "" {
		entry["name"] = name
	}
	xmpp_rooms_writing(room)
	c.l.store("rooms", rooms)
	// Joined again, its bookmark is not to be withdrawn (oust).
	c.withdrawal(room, false)
	return true
}

// unkeep stops keeping a room in the account's data. Called with order held
// (keep).
func (c *xmpp_client) unkeep(room string) {
	rooms := xmpp_rooms(c.l)
	if _, kept := rooms[room]; kept {
		delete(rooms, room)
		c.l.store("rooms", rooms)
	}
}

// xmpp_present is a join tried again (join's again) of a room the session
// is in already, with no join of it under way: it asks nothing.
var xmpp_present = errors.New("the room is joined already")

// xmpp_unwanted is a join tried again (join's again) of a room the user has
// left since the session began (dropped), which the passes over the rooms the
// account keeps read before the leave: it asks nothing.
var xmpp_unwanted = errors.New("the room was left")

// xmpp_join_waiting runs as a join finds another of the room under way and
// waits for its answer; xmpp_join_sending as a join has begun its attempt and
// is about to send its presence; xmpp_join_answered as a join has its answer,
// before it returns. Tests watch and hold them there.
var (
	xmpp_join_waiting  = func(room string) {}
	xmpp_join_sending  = func(room string) {}
	xmpp_join_answered = func(room string, err error) {}
)

// join enters a room under a nick and waits for the room to confirm, asking
// for the history since a moment, never later than now, or for the latest
// messages the first time, and answers the nick the room was joined under. A
// join of a room another join of which is under way asks nothing: it waits
// for that one's answer, which is its own, unless that one's nick was taken
// and its own is another, or that one ended with no answer for a reason of
// its own (abandoned) - its caller gone, no answer in time - when this one
// asks for itself. One tried again (again) asks nothing of a room the session
// is in with no join of it under way, the judging and the join's beginning
// under one hold, and answers xmpp_present; a join under way it waits for as
// any join does, so a passing refusal of that one is its own, to be tried
// again. Nor does it ask anything of a room the user has left since the
// session began, answering xmpp_unwanted.
func (c *xmpp_client) join(ctx context.Context, room string, nick string, since int64, again bool) (string, error) {
	history := `<history maxstanzas="20"/>`
	since = min(since, now())
	if since > 0 {
		history = `<history since="` + time.Unix(since, 0).UTC().Format(time.RFC3339) + `"/>`
	}
	var j *xmpp_attempt
	for j == nil {
		c.lock.Lock()
		under := c.joins[room]
		if again && c.dropped[room] {
			c.lock.Unlock()
			return "", xmpp_unwanted
		}
		if _, present := c.rooms[room]; again && present && under == nil {
			c.lock.Unlock()
			return "", xmpp_present
		}
		if under == nil {
			j = &xmpp_attempt{nick: nick, done: make(chan struct{}), prior: c.rooms[room]}
			c.joins[room] = j
			c.rooms[room] = nick
			delete(c.left, room)
			c.lock.Unlock()
			break
		}
		c.lock.Unlock()
		xmpp_join_waiting(room)
		select {
		case <-under.done:
		case <-ctx.Done():
			return "", ctx.Err()
		}
		if under.abandoned {
			if err := ctx.Err(); err != nil {
				return "", err
			}
			continue
		}
		if !xmpp_taken(under.err) || under.nick == nick {
			if under.err != nil {
				return "", under.err
			}
			return under.nick, nil
		}
	}
	// The presence goes only while the attempt is open, with order held, so
	// a leave that gave it up meanwhile is not undone by it (room_leave). It
	// shows the user's presence as it is as it goes, since announce sends
	// none to a room before its join's has gone (sent).
	xmpp_join_sending(room)
	open := false
	var err error
	c.ordered(func() {
		c.lock.Lock()
		open = c.joins[room] == j
		c.lock.Unlock()
		if !open {
			return
		}
		status, message := linked_presence(c.l)
		inner := ""
		if show := xmpp_show(status); show != "" {
			inner += `<show>` + show + `</show>`
		}
		if message != "" {
			inner += `<status>` + xmpp_escape(message) + `</status>`
		}
		err = c.send(ctx, `<presence xmlns="jabber:client" to="`+xmpp_escape(room+"/"+nick)+`"><x xmlns="http://jabber.org/protocol/muc">`+history+`</x>`+inner+`</presence>`)
		j.sent = true
	})
	if !open {
		<-j.done
	} else if err != nil {
		c.unjoin(room, j, err)
	} else {
		// A refusal took the room from the session as it came (joined).
		select {
		case <-j.done:
		case <-time.After(xmpp_query_timeout):
			c.unjoin(room, j, fmt.Errorf("the room did not answer"))
		case <-ctx.Done():
			c.unjoin(room, j, ctx.Err())
		}
	}
	xmpp_join_answered(room, j.err)
	if j.err != nil {
		return "", j.err
	}
	return nick, nil
}

// depart records that a room was left or given up, so what it says after is
// set aside (presence), as is what was queued for the app before telling of
// it (current), and drops the rooms left longer ago than that matters.
// Called with c.lock held.
func (c *xmpp_client) depart(room string) {
	if c.left == nil {
		c.left = map[string]xmpp_departure{}
	}
	at := now()
	for r, departure := range c.left {
		if at-departure.at >= xmpp_left_seconds {
			delete(c.left, r)
		}
	}
	c.sequence++
	c.left[room] = xmpp_departure{at: at, sequence: c.sequence}
}

// forget drops a room from the session, giving up a join of it under way,
// and from the work of the passes over the rooms the account keeps (dropped).
// Only a room the session was in or joining is departed: a one-to-one
// conversation left is a contact still, whose presence is told as ever.
func (c *xmpp_client) forget(room string) {
	c.lock.Lock()
	j := c.joins[room]
	_, present := c.rooms[room]
	delete(c.rooms, room)
	delete(c.joins, room)
	if present || j != nil {
		c.depart(room)
	}
	if c.dropped != nil {
		c.dropped[room] = true
	}
	delete(c.outages, room)
	c.lock.Unlock()
	if j != nil {
		j.settle(context.Canceled)
	}
}

// disco asks an address what it is: its identities and features.
func (c *xmpp_client) disco(ctx context.Context, to string) ([]struct{ Category, Type, Name string }, []string, error) {
	var answer struct {
		xmpp_head
		Identities []struct {
			Category string `xml:"category,attr"`
			Type     string `xml:"type,attr"`
			Name     string `xml:"name,attr"`
		} `xml:"http://jabber.org/protocol/disco#info query>identity"`
		Features []struct {
			Var string `xml:"var,attr"`
		} `xml:"http://jabber.org/protocol/disco#info query>feature"`
	}
	if err := c.query(ctx, `<iq xmlns="jabber:client" type="get" to="`+xmpp_escape(to)+`"><query xmlns="http://jabber.org/protocol/disco#info"/></iq>`, &answer); err != nil {
		return nil, nil, err
	}
	var identities []struct{ Category, Type, Name string }
	for _, i := range answer.Identities {
		identities = append(identities, struct{ Category, Type, Name string }{i.Category, i.Type, i.Name})
	}
	var features []string
	for _, f := range answer.Features {
		features = append(features, f.Var)
	}
	return identities, features, nil
}

// room_name is a room's name as it gives it, else its local part.
func (c *xmpp_client) room_name(ctx context.Context, room string) string {
	identities, _, err := c.disco(ctx, room)
	if err == nil {
		for _, i := range identities {
			if i.Category == "conference" && i.Name != "" {
				return i.Name
			}
		}
	}
	address, _ := jid.Parse(room)
	return address.Localpart()
}

// service finds the account's server's service of a kind: a room service, or
// the file upload service, by asking each of the server's items.
func (c *xmpp_client) service(ctx context.Context, kind string) (string, error) {
	c.lock.Lock()
	found := c.services[kind]
	c.lock.Unlock()
	if found != "" {
		return found, nil
	}
	var items struct {
		xmpp_head
		Items []struct {
			JID string `xml:"jid,attr"`
		} `xml:"http://jabber.org/protocol/disco#items query>item"`
	}
	domain := c.address.Domainpart()
	if err := c.query(ctx, `<iq xmlns="jabber:client" type="get" to="`+xmpp_escape(domain)+`"><query xmlns="http://jabber.org/protocol/disco#items"/></iq>`, &items); err != nil {
		return "", err
	}
	candidates := []string{domain}
	for _, item := range items.Items {
		candidates = append(candidates, item.JID)
	}
	for _, candidate := range candidates {
		identities, features, err := c.disco(ctx, candidate)
		if err != nil {
			continue
		}
		match := false
		switch kind {
		case "rooms":
			for _, i := range identities {
				match = match || (i.Category == "conference" && i.Type == "text")
			}
		case "upload":
			match = slices.Contains(features, "urn:xmpp:http:upload:0")
		}
		if match {
			c.lock.Lock()
			c.services[kind] = candidate
			c.lock.Unlock()
			return candidate, nil
		}
	}
	return "", fmt.Errorf("the server has no %s service", kind)
}

// room_join joins a room by its address and keeps it, answering its name. An
// address that is not a room is refused.
func (c *xmpp_client) room_join(ctx context.Context, address string) (string, string, error) {
	room, err := xmpp_address(address)
	if err != nil {
		return "", "", xmpp_unknown{err.Error()}
	}
	identities, _, err := c.disco(ctx, room.String())
	if err != nil {
		return "", "", xmpp_unknown{"the room could not be reached: " + err.Error()}
	}
	name := ""
	conference := false
	for _, i := range identities {
		if i.Category == "conference" {
			conference = true
			name = i.Name
		}
	}
	if !conference {
		return "", "", xmpp_unknown{"not a room"}
	}
	if name == "" {
		name = room.Localpart()
	}
	nick, err := c.seat(ctx, room.String(), xmpp_nicks("", c.address.Localpart(), ""), 0, false)
	if err != nil {
		return "", "", err
	}
	// A leave once the room answered gave the join up, as one before it
	// does (forget): nothing is kept or bookmarked.
	kept := false
	c.ordered(func() { kept = c.keep(room.String(), nick, name) })
	if !kept {
		return "", "", context.Canceled
	}
	c.bookmark(ctx, room.String(), name, nick)
	return room.String(), name, nil
}

// seat joins a room under the first of the nicknames given that no one there
// already goes by (xmpp_nicks), and answers the one it took: another join's,
// where it waited for one under way (join). One tried again (again) asks
// nothing of a room the session is in already.
func (c *xmpp_client) seat(ctx context.Context, room string, nicks []string, since int64, again bool) (string, error) {
	var err error
	for _, candidate := range nicks {
		var nick string
		if nick, err = c.join(ctx, room, candidate, since, again); !xmpp_taken(err) {
			return nick, err
		}
	}
	return "", err
}

// room_create makes a room on the account's server for the people given:
// persistent, members only, with each person's address shown to the others,
// each made a member and invited.
func (c *xmpp_client) room_create(ctx context.Context, people []string, name string) (string, error) {
	service, err := c.service(ctx, "rooms")
	if err != nil {
		return "", err
	}
	room := strings.ToLower(uid()) + "@" + service
	nick := c.address.Localpart()
	if _, err := c.join(ctx, room, nick, 0, false); err != nil {
		return "", err
	}
	form := `<x xmlns="jabber:x:data" type="submit"><field var="FORM_TYPE"><value>http://jabber.org/protocol/muc#roomconfig</value></field><field var="muc#roomconfig_roomname"><value>` + xmpp_escape(name) + `</value></field><field var="muc#roomconfig_persistentroom"><value>1</value></field><field var="muc#roomconfig_membersonly"><value>1</value></field><field var="muc#roomconfig_publicroom"><value>0</value></field><field var="muc#roomconfig_whois"><value>anyone</value></field></x>`
	if err := c.query(ctx, `<iq xmlns="jabber:client" type="set" to="`+xmpp_escape(room)+`"><query xmlns="http://jabber.org/protocol/muc#owner">`+form+`</query></iq>`, &xmpp_head{}); err != nil {
		c.room_leave(ctx, room)
		return "", fmt.Errorf("the room could not be set up: %v", err)
	}
	var items strings.Builder
	for _, person := range people {
		items.WriteString(`<item affiliation="member" jid="` + xmpp_escape(person) + `"/>`)
	}
	if err := c.query(ctx, `<iq xmlns="jabber:client" type="set" to="`+xmpp_escape(room)+`"><query xmlns="http://jabber.org/protocol/muc#admin">`+items.String()+`</query></iq>`, &xmpp_head{}); err != nil {
		debug("XMPP account %s: members of %s not set: %v", c.l.id, room, err)
	}
	for _, person := range people {
		c.send(ctx, `<message xmlns="jabber:client" to="`+xmpp_escape(person)+`" id="`+xmpp_escape(uid())+`"><x xmlns="jabber:x:conference" jid="`+xmpp_escape(room)+`"/></message>`)
	}
	// A room left meanwhile is neither kept nor bookmarked (room_join).
	kept := false
	c.ordered(func() { kept = c.keep(room, nick, name) })
	if !kept {
		return "", context.Canceled
	}
	c.bookmark(ctx, room, name, nick)
	return room, nil
}

// xmpp_leave_sent runs as a leave has sent its unavailable, with order held
// still (room_leave); tests hold one there.
var xmpp_leave_sent = func(room string) {}

// room_leave leaves a room and stops keeping it.
func (c *xmpp_client) room_leave(ctx context.Context, room string) {
	// A join of the room under way is given up and the unavailable sent with
	// order held, so its presence cannot follow the leave (join). The room is
	// forgotten before the unavailable goes, so the room's word on it is not
	// taken for the answer to a join given up; and no longer kept with order
	// held still, as every change to the rooms kept is (keep).
	c.ordered(func() {
		c.lock.Lock()
		nick := c.rooms[room]
		c.lock.Unlock()
		c.forget(room)
		if nick != "" {
			c.send(ctx, `<presence xmlns="jabber:client" type="unavailable" to="`+xmpp_escape(room+"/"+nick)+`"/>`)
		}
		c.unkeep(room)
		xmpp_leave_sent(room)
	})
	c.unbookmark(ctx, room)
}

// === Sending ===

// xmpp_target reads a conversation's address: a person or a room, with the
// prefix chat keeps it under.
func xmpp_target(conversation string) (jid.JID, error) {
	address, err := jid.Parse(strings.TrimPrefix(conversation, "xmpp:"))
	if err != nil || address.Domainpart() == "" {
		return jid.JID{}, fmt.Errorf("invalid conversation")
	}
	return address, nil
}

// kind is the message type a conversation takes: a room's or a person's.
func (c *xmpp_client) kind(address jid.JID) string {
	c.lock.Lock()
	defer c.lock.Unlock()
	if _, room := c.rooms[address.String()]; room && address.Resourcepart() == "" {
		return "groupchat"
	}
	return "chat"
}

// message_send sends a message of a conversation: its text, or a file by its
// address, a reply to another, or a correction of an earlier one. The id is
// the app's, so the room's echo is known.
func (c *xmpp_client) message_send(ctx context.Context, conversation string, id string, body string, file string, reply string, correct string) error {
	return c.message_out(ctx, conversation, id, omemo_outgoing{body: body, file: file, reply: reply, correct: correct})
}

// message_out sends a message of a conversation as it goes, in the clear
// where the conversation was encrypted and can no longer be only where the
// user chose so.
func (c *xmpp_client) message_out(ctx context.Context, conversation string, id string, o omemo_outgoing) error {
	to, err := xmpp_target(conversation)
	if err != nil {
		return err
	}
	kind := c.kind(to)
	// A conversation whose people have OMEMO devices is encrypted.
	sealed, err := omemo_seal_outgoing(ctx, c.l.user, c.l.id, to, kind == "groupchat", o)
	if err != nil {
		return err
	}
	text := xmpp_message_text(to.String(), kind, id, o.body, o.file, o.reply, o.correct, sealed)
	c.lock.Lock()
	if timer := c.typing[conversation]; timer != nil {
		timer.Stop()
		delete(c.typing, conversation)
	}
	if kind == "groupchat" {
		c.sent[id] = now()
		for sent, at := range c.sent {
			if at < now()-86400 {
				delete(c.sent, sent)
			}
		}
	}
	c.lock.Unlock()
	return c.send(ctx, text)
}

// xmpp_message_text writes a message of a conversation: its text, or a file by
// its address, a reply to another, or a correction of an earlier one, asking
// to be marked as read and, between two people, for a receipt.
func xmpp_message_text(to string, kind string, id string, body string, file string, reply string, correct string, sealed string) string {
	var b strings.Builder
	b.WriteString(`<message xmlns="jabber:client" to="` + xmpp_escape(to) + `" type="` + kind + `" id="` + xmpp_escape(id) + `">`)
	if file != "" {
		body = file
	}
	switch {
	case sealed != "":
		// Encrypted by the account's OMEMO device, with the text clients
		// that cannot read it show.
		b.WriteString(`<body>` + xmpp_escape(omemo_fallback) + `</body>` + sealed + `<encryption xmlns="` + omemo_ns_eme + `" namespace="` + omemo_legacy + `" name="OMEMO"/><store xmlns="` + omemo_ns_hints + `"/>`)
	case file != "":
		b.WriteString(`<body>` + xmpp_escape(body) + `</body><x xmlns="jabber:x:oob"><url>` + xmpp_escape(file) + `</url></x>`)
	default:
		b.WriteString(`<body>` + xmpp_escape(body) + `</body>`)
	}
	if correct != "" {
		b.WriteString(`<replace xmlns="urn:xmpp:message-correct:0" id="` + xmpp_escape(correct) + `"/>`)
	} else {
		b.WriteString(`<markable xmlns="urn:xmpp:chat-markers:0"/>`)
		if kind == "chat" {
			b.WriteString(`<request xmlns="urn:xmpp:receipts"/>`)
		}
	}
	if reply != "" {
		b.WriteString(`<reply xmlns="urn:xmpp:reply:0" id="` + xmpp_escape(reply) + `"/>`)
	}
	b.WriteString(`<active xmlns="http://jabber.org/protocol/chatstates"/><origin-id xmlns="urn:xmpp:sid:0" id="` + xmpp_escape(id) + `"/></message>`)
	return b.String()
}

// The text a withdrawal carries for clients that cannot apply one.
const xmpp_withdrawn = "/me retracted a previous message, but it's unsupported by your client." // i18n-ok: protocol text other clients show, not Mochi's

// xmpp_retraction is what withdraws a message (XEP-0424): the retraction
// naming it, the text a client that cannot apply it shows instead, marked as
// that so one that can shows nothing, and the hint that keeps it in archives
// that do not know it.
func xmpp_retraction(id string) string {
	return `<retract xmlns="urn:xmpp:message-retract:1" id="` + xmpp_escape(id) + `"/><fallback xmlns="urn:xmpp:fallback:0" for="urn:xmpp:message-retract:1"/><body>` + xmpp_escape(xmpp_withdrawn) + `</body><store xmlns="urn:xmpp:hints"/>`
}

// retract withdraws a message the account sent, by the id it has in the
// conversation: the room's for a room.
func (c *xmpp_client) retract(ctx context.Context, conversation string, id string) error {
	if message, found := strings.CutPrefix(id, xmpp_reaction_prefix); found {
		return c.react(ctx, conversation, message, "")
	}
	to, err := xmpp_target(conversation)
	if err != nil {
		return err
	}
	return c.send(ctx, `<message xmlns="jabber:client" to="`+xmpp_escape(to.String())+`" type="`+c.kind(to)+`" id="`+xmpp_escape(uid())+`">`+xmpp_retraction(id)+`</message>`)
}

// react sends the user's reaction to a message, replacing the one before; an
// empty one withdraws it (XEP-0444). In a room the message is named by the id
// the room gave it.
func (c *xmpp_client) react(ctx context.Context, conversation string, message string, emoji string) error {
	to, err := xmpp_target(conversation)
	if err != nil {
		return err
	}
	return c.send(ctx, xmpp_make("message", xmpp_reactions(message, emoji), "to", to.String(), "type", c.kind(to), "id", uid()).text(xmpp_ns_client))
}

// type_state tells a conversation the user is typing, and that they stopped
// once xmpp_pause passes with no more.
func (c *xmpp_client) type_state(ctx context.Context, conversation string, typing bool) error {
	to, err := xmpp_target(conversation)
	if err != nil {
		return err
	}
	kind := c.kind(to)
	state := "paused"
	if typing {
		state = "composing"
	}
	c.lock.Lock()
	if timer := c.typing[conversation]; timer != nil {
		timer.Stop()
		delete(c.typing, conversation)
	}
	if typing {
		c.typing[conversation] = time.AfterFunc(xmpp_pause, func() {
			c.lock.Lock()
			delete(c.typing, conversation)
			c.lock.Unlock()
			c.send(context.Background(), `<message xmlns="jabber:client" to="`+xmpp_escape(to.String())+`" type="`+kind+`"><paused xmlns="http://jabber.org/protocol/chatstates"/><no-store xmlns="urn:xmpp:hints"/></message>`)
		})
	}
	c.lock.Unlock()
	return c.send(ctx, `<message xmlns="jabber:client" to="`+xmpp_escape(to.String())+`" type="`+kind+`"><`+state+` xmlns="http://jabber.org/protocol/chatstates"/><no-store xmlns="urn:xmpp:hints"/></message>`)
}

// display tells a person the user has read their messages up to one: only
// the one they marked as wanting it, as the markers ask, and not in a room.
func (c *xmpp_client) display(ctx context.Context, conversation string, id string) error {
	to, err := xmpp_target(conversation)
	if err != nil {
		return err
	}
	if c.kind(to) == "groupchat" {
		return nil
	}
	c.lock.Lock()
	marked := c.markable[conversation]
	c.lock.Unlock()
	if marked == "" || marked != id {
		return nil
	}
	return c.send(ctx, `<message xmlns="jabber:client" to="`+xmpp_escape(to.String())+`" type="chat" id="`+xmpp_escape(uid())+`"><displayed xmlns="urn:xmpp:chat-markers:0" id="`+xmpp_escape(id)+`"/><store xmlns="urn:xmpp:hints"/></message>`)
}

// upload puts a file on the server's upload service and answers where it can
// be fetched, for a message to name.
func (c *xmpp_client) upload(ctx context.Context, content []byte, kind string, name string) (map[string]any, error) {
	service, err := c.service(ctx, "upload")
	if err != nil {
		return nil, err
	}
	if kind == "" {
		kind = "application/octet-stream"
	}
	var slot struct {
		xmpp_head
		Put struct {
			URL     string `xml:"url,attr"`
			Headers []struct {
				Name  string `xml:"name,attr"`
				Value string `xml:",chardata"`
			} `xml:"header"`
		} `xml:"urn:xmpp:http:upload:0 slot>put"`
		Get struct {
			URL string `xml:"url,attr"`
		} `xml:"urn:xmpp:http:upload:0 slot>get"`
	}
	request := `<iq xmlns="jabber:client" type="get" to="` + xmpp_escape(service) + `"><request xmlns="urn:xmpp:http:upload:0" filename="` + xmpp_escape(name) + `" size="` + strconv.Itoa(len(content)) + `" content-type="` + xmpp_escape(kind) + `"/></iq>`
	if err := c.query(ctx, request, &slot); err != nil {
		return nil, err
	}
	if !strings.HasPrefix(slot.Put.URL, "https://") || !strings.HasPrefix(slot.Get.URL, "https://") {
		return nil, fmt.Errorf("the upload service gave no secure address")
	}
	put, err := http.NewRequestWithContext(ctx, "PUT", slot.Put.URL, bytes.NewReader(content))
	if err != nil {
		return nil, err
	}
	put.Header.Set("Content-Type", kind)
	for _, h := range slot.Put.Headers {
		// Only these may be set by the slot (XEP-0363).
		switch strings.ToLower(h.Name) {
		case "authorization", "cookie", "expires":
			put.Header.Set(h.Name, strings.TrimSpace(h.Value))
		}
	}
	response, err := network_send(ctx, c.l.user, "", strings.ToLower(put.URL.Hostname())+"|"+c.l.id, put, 0)
	if err != nil {
		return nil, err
	}
	response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return nil, fmt.Errorf("the upload service answered %d", response.StatusCode)
	}
	return map[string]any{"url": slot.Get.URL, "name": name, "type": kind, "size": len(content)}, nil
}
