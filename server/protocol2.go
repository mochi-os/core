// Mochi server: Protocol 2 — framing, codec, and canonical-CBOR helpers.
//
// /mochi/2/messages and /mochi/2/stream share the wire framing defined
// here. See claude/plans/protocol2.md for the full design.
//
// Frame layout on the wire:
//
//   +--------+--------+--------+--------+
//   |     Length (uint32, big-endian)   |   4 bytes
//   +--------+--------+--------+--------+
//   |                                   |
//   |   CBOR envelope (Length bytes)    |   ≤ frame_maximum
//   |                                   |
//   +-----------------------------------+
//
// Both protocols loop on the same stream — frames bracket the message;
// the stream stays open across many frames.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"crypto/ed25519"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"time"

	cbor "github.com/fxamacker/cbor/v2"
	zstd "github.com/klauspost/compress/zstd"
)

const (
	// Protocol IDs registered with libp2p.
	protocol_messages = "/mochi/2/messages"
	protocol_stream   = "/mochi/2/stream"

	// Wire / framing limits.
	frame_maximum         = 16 * 1024 * 1024 // 16 MB defensive cap
	frame_length_size     = 4                // big-endian uint32 prefix
	frame_diagnostic_size = 256              // hex log on CBOR decode failure
	challenge_size_v2     = 32               // hello.Challenge length
	id_length_maximum     = 64               // maximum Frame.ID / message id length; enforced by envelope_valid
	services_maximum      = 32               // most services a sender may say it handles; enforced by envelope_valid

	// frame_control_maximum caps every frame but a message: routing, handshake
	// and replies carry no content, and a peer must not have this host decode
	// megabytes of anything before it has sent a message at all. An ack is the
	// largest, and write_replies splits its batches well inside this.
	frame_control_maximum = 64 * 1024
	frame_body_initial    = 64 * 1024 // a body's buffer to start with; grown as its bytes arrive

	// Pre-open bounds on /mochi/2/stream: a peer that keeps claiming without
	// opening spends our verifies and a goroutine. Real openers send one claim.
	stream_claims_maximum = 64               // claim frames accepted before open
	stream_open_timeout   = 30 * time.Second // whole pre-open phase, cleared after

	// The same bounds on /mochi/2/messages. Claims cost a verify each and prove
	// frames cost a signature and a lookup each, so both are budgeted - but a
	// delivered message hands budget back (Receiver.credit). What is bounded is
	// frames the peer has not backed with traffic, not the lifetime total: a
	// sender must claim once per entity it speaks for, so the total is however
	// many entities the far side hosts, which is not a number this host may cap.
	messages_claims_maximum = 64               // unbacked claim frames per stream
	messages_proves_maximum = 64               // unbacked prove frames per stream
	messages_ready_timeout  = 30 * time.Second // until the first message, cleared after
	// Entities one stream may hold claims for. A claim is returned once, by the
	// first message from its entity a handler takes, so the claims budget alone
	// lets a peer whose minted entities each send one message grow the record
	// for the life of the stream. Past it the stream is reset, and a sender
	// speaking for more entities than this opens another.
	messages_claimed_maximum = 10000

	// Undecodable messages answered per stream (Receiver.refuse) before it is
	// reset. Each costs a second, lenient pass over its body; a sender whose
	// messages keep failing to decode is sending this host work and nothing else.
	messages_undecodable_maximum = 64

	// Codec byte values (Frame.Codec).
	codec_none = 0
	codec_zstd = 1

	// Compression threshold — payloads smaller than this skip zstd.
	codec_threshold = 512

	// Domain separators for the per-stream claim signature.
	claim_domain = "mochi/2/claim/2"
	// responder_domain separates the answering side's possession proof
	// from the calling side's claim. See responder_signable.
	responder_domain = "mochi/2/responder/1"
)

// Type vocabulary for Frame.Type. Receivers MUST close the stream on an
// unknown Type per the framing-errors policy.
const (
	frame_type_hello   = "hello"   // shared
	frame_type_caps    = "caps"    // shared
	frame_type_claim   = "claim"   // shared
	frame_type_ack     = "ack"     // shared
	frame_type_fail    = "fail"    // shared
	frame_type_message = "message" // /mochi/2/messages only
	frame_type_ping    = "ping"    // /mochi/2/messages only
	frame_type_pong    = "pong"    // /mochi/2/messages only
	frame_type_bye     = "bye"     // /mochi/2/messages only
	frame_type_open    = "open"    // /mochi/2/stream only
	frame_type_prove   = "prove"   // /mochi/2/messages only — demand the far side prove it holds an entity
)

// Failure reason vocabulary carried on Frame.Reason for fail frames.
// See claude/plans/protocol2.md for resolver semantics.
const (
	fail_unsupported   = "unsupported"
	fail_unknown_user  = "unknown_user"
	fail_buffer_full   = "buffer_full"
	fail_handler_panic = "handler_panic"
	fail_transient     = "transient"
	fail_unclaimed     = "unclaimed"
	// fail_unproven: the target entity is hosted here but this host could
	// not sign for it, so it refuses to serve rather than answer
	// unauthenticated. Distinct from fail_unknown_user, which means the
	// entity is not here at all.
	fail_unproven = "unproven"
)

// fail_disposition is what becomes of a message its receiver answers with a
// failure reason. A dropped message is given up at once, since no retry can
// change the answer, and the sending app hears of it as the error event code,
// with detail as its reason, when code is set. Any other is sent again.
type fail_disposition struct {
	drop   bool
	code   string
	detail string
}

// fail_dispositions is the one table of what each failure reason means for a
// message: Sender.resolve_fail, the Sender's proofs, queue_reply.fail,
// local_reply.fail, the dedup record (message_end) and the error event a drop
// raises (error_code_for_nack) all read it. A reason missing from it - empty,
// or one a newer peer sends - is sent again.
var fail_dispositions = map[string]fail_disposition{
	fail_unsupported:   {drop: true, code: error_code_message_rejected, detail: "unsupported"},
	fail_unknown_user:  {drop: true, code: error_code_message_unknown, detail: "unknown"},
	fail_buffer_full:   {},
	fail_handler_panic: {},
	fail_transient:     {},
	fail_unclaimed:     {},
	fail_unproven:      {},
}

// fail_retryable reports whether a failure reason leaves the sender still
// expecting to deliver the message.
func fail_retryable(reason string) bool {
	return !fail_dispositions[reason].drop
}

// Frame is the on-wire envelope shared by /mochi/2/messages and
// /mochi/2/stream. The routing field names (`from`, `to`, etc.) keep
// their original wire keys; new fields use single-word names per
// project convention.
type Frame struct {
	Type      string   `cbor:"type"`
	ID        string   `cbor:"id,omitempty"`
	Replies   []string `cbor:"replies,omitempty"`
	From      string   `cbor:"from,omitempty"`
	To        string   `cbor:"to,omitempty"`
	Service   string   `cbor:"service,omitempty"`
	Event     string   `cbor:"event,omitempty"`
	FromApp   string   `cbor:"from-app,omitempty"`
	Services  []string `cbor:"from-services,omitempty"`
	Signature []byte   `cbor:"signature,omitempty"` // claim frames, and the proof an ack to a stream open carries
	Reason    string   `cbor:"reason,omitempty"`

	// New per-message fields.
	Codec   byte           `cbor:"codec,omitempty"`
	Content map[string]any `cbor:"content,omitempty"` // message frames only — /mochi/2/stream ships content as the first post-ack CBOR segment instead
	Data    []byte         `cbor:"data,omitempty"`    // message frames only — packed post-content CBOR segments (the handler reads them with e.read)

	// Handshake-only fields.
	Challenge []byte   `cbor:"challenge,omitempty"`
	Version   int      `cbor:"version,omitempty"`
	Session   string   `cbor:"session,omitempty"`
	Codecs    []string `cbor:"codecs,omitempty"`
	Features  []string `cbor:"features,omitempty"`
}

// frame_codec_supported reports whether codec b is one this build can
// decode. Used for capability validation; sender MUST NOT set a Codec
// the receiver didn't advertise, so this only catches buggy/hostile
// senders.
func frame_codec_supported(b byte) bool {
	switch b {
	case codec_none, codec_zstd:
		return true
	}
	return false
}

// frame_type_known reports whether t is a Type this build handles. An
// unknown Type is a protocol violation; the receiver closes the stream.
func frame_type_known(t string) bool {
	switch t {
	case frame_type_hello, frame_type_caps, frame_type_claim,
		frame_type_ack, frame_type_fail,
		frame_type_message, frame_type_ping, frame_type_pong, frame_type_bye,
		frame_type_open, frame_type_prove:
		return true
	}
	return false
}

// CBOR encoding: a single permissive decoder is shared across the
// process. The canonical encoder for signed payloads lives separately
// (canonical_encoder) so SortBytewiseLexical is applied to signed bytes
// only, not to every frame on the wire.
var (
	canonical_encoder cbor.EncMode
	zstd_encoder      *zstd.Encoder
	zstd_decoder      *zstd.Decoder
	codec_init        sync.Once
)

// protocol2_init wires the canonical CBOR encoder and zstd singletons.
// Called from main() ordering before net_start. Idempotent.
func protocol2_init() {
	codec_init.Do(func() {
		var err error
		canonical_encoder, err = cbor.EncOptions{
			Sort: cbor.SortBytewiseLexical,
		}.EncMode()
		if err != nil {
			panic(fmt.Sprintf("protocol2: canonical encoder init failed: %v", err))
		}
		zstd_encoder, err = zstd.NewWriter(nil,
			zstd.WithEncoderLevel(zstd.SpeedDefault))
		if err != nil {
			panic(fmt.Sprintf("protocol2: zstd encoder init failed: %v", err))
		}
		zstd_decoder, err = zstd.NewReader(nil,
			zstd.WithDecoderConcurrency(0),
			// Bound the DECOMPRESSED size: frame_maximum caps the wire frame, but a
			// small zstd bomb expands without limit and exhausts memory before the
			// claimed entity is authenticated.
			zstd.WithDecoderMaxMemory(frame_maximum))
		if err != nil {
			panic(fmt.Sprintf("protocol2: zstd decoder init failed: %v", err))
		}
	})
}

// deadline_exceeded reports whether err is a read deadline firing rather than a
// real protocol or transport failure. The two muxers disagree on the sentinel -
// QUIC surfaces os.ErrDeadlineExceeded, yamux its own net.Error - so test both.
// frame_read and hello_read wrap with %w, so the chain unwraps to here.
func deadline_exceeded(err error) bool {
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var timeout net.Error
	return errors.As(err, &timeout) && timeout.Timeout()
}

// frame_read decodes one Frame from r. Returns io.EOF on clean stream close
// before the first byte of a new frame. A *frame_undecodable is a whole body
// that would not decode: the length prefix said where it ended and it has been
// read, so the stream's framing is intact and the caller may answer it and read
// on. Any other error means the caller MUST close the stream - frame boundaries
// are ambiguous after a bad length or a partial read.
func frame_read(r io.Reader) (*Frame, error) {
	var lenbuf [frame_length_size]byte
	if _, err := io.ReadFull(r, lenbuf[:]); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint32(lenbuf[:])
	if length == 0 {
		return nil, fmt.Errorf("frame: zero length")
	}
	if length > frame_maximum {
		return nil, fmt.Errorf("frame: oversized length %d > %d", length, frame_maximum)
	}
	// Grown as the body arrives, not allocated at the length the prefix claims:
	// four bytes would otherwise pin 16 MB for as long as the peer takes to send
	// the rest, or never sends it.
	var buffer bytes.Buffer
	buffer.Grow(min(int(length), frame_body_initial))
	if n, err := io.CopyN(&buffer, r, int64(length)); err != nil {
		// The errors io.ReadFull gives: EOF only when nothing of the body came.
		if n > 0 && errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("frame: truncated body (wanted %d, got %d): %w", length, n, err)
	}
	body := buffer.Bytes()
	undecodable := func(err error) error {
		head := body
		if len(head) > frame_diagnostic_size {
			head = head[:frame_diagnostic_size]
		}
		return &frame_undecodable{body: body, err: fmt.Errorf("frame: cbor decode failed (%d bytes, first %d hex=%x): %w",
			length, len(head), head, err)}
	}
	// Counted before anything is built: the per-container caps bound each
	// array and map, not how many there are.
	if err := cbor_items(body); err != nil {
		return nil, undecodable(err)
	}
	// Only a message carries content. Any other frame is identified from its
	// head, without building the rest, before a body past the control size is
	// decoded.
	if length > frame_control_maximum {
		if head, ok := frame_identify(body); ok && head.Type != frame_type_message {
			return nil, fmt.Errorf("frame: %q of %d bytes > %d", head.Type, length, frame_control_maximum)
		}
	}
	var f Frame
	if err := cbor_decode_mode.Unmarshal(body, &f); err != nil {
		return nil, undecodable(err)
	}
	if f.Type == "" {
		return nil, fmt.Errorf("frame: missing Type")
	}
	if !frame_type_known(f.Type) {
		return nil, fmt.Errorf("frame: unknown Type %q", f.Type)
	}
	if f.Type != frame_type_message && (length > frame_control_maximum || f.Content != nil || f.Data != nil) {
		return nil, fmt.Errorf("frame: %q carries content or is over %d bytes", f.Type, frame_control_maximum)
	}
	return &f, nil
}

// frame_undecodable is a frame whose whole body arrived and would not decode.
type frame_undecodable struct {
	body []byte
	err  error
}

func (e *frame_undecodable) Error() string { return e.err.Error() }
func (e *frame_undecodable) Unwrap() error { return e.err }

// frame_lenient reads what identifies a frame the strict decoder refused. Its
// caps are the library's ceilings rather than cbor_decode_mode's: the body is
// already bounded by frame_maximum, and the fields it fills are two strings, so
// whatever it reads past is skipped, not built.
var frame_lenient = must(cbor.DecOptions{
	MaxNestedLevels:  65535,
	MaxArrayElements: 2147483647,
	MaxMapPairs:      2147483647,
	UTF8:             cbor.UTF8DecodeInvalid,
}.DecMode())

// frame_head is what frame_identify reads of a frame without decoding the rest.
type frame_head struct {
	Type string `cbor:"type"`
	ID   string `cbor:"id"`
	From string `cbor:"from"`
	To   string `cbor:"to"`
}

// frame_identify reads the type, id, sender and target of a frame's body without
// building the rest, or reports that the body is not a frame at all.
func frame_identify(body []byte) (frame_head, bool) {
	var head frame_head
	if err := frame_lenient.Unmarshal(body, &head); err != nil {
		return frame_head{}, false
	}
	return head, true
}

// frame_refused marks a frame this host will not send because no receiver
// would decode it. Nothing of it has been written, so the stream is intact; a
// refused message is dropped as fail_unsupported, the answer its receiver would
// give, and the sending app hears it as rejected.
var frame_refused = errors.New("frame refused")

// frame_check holds an outgoing message frame to what a receiver decodes:
// cbor_decode_mode's caps on array elements, map pairs and nesting, and the
// budget on data items. They are the same constants on every peer and are not
// negotiated. Checked on the frame
// as encoded, since the envelope is one level of nesting above the content,
// but without Data: a byte string counts against none of the caps, and it is
// the part that can run to megabytes. The size cap depends on compression,
// which is chosen per stream, so frame_write applies it.
func frame_check(f *Frame) error {
	shape := *f
	shape.Data = nil
	body, err := cbor.Marshal(&shape)
	if err != nil {
		return fmt.Errorf("%w: cbor encode failed: %v", frame_refused, err)
	}
	if err := cbor_check(body); err != nil {
		return fmt.Errorf("%w: %v", frame_refused, err)
	}
	return nil
}

// frame_write encodes f and writes it to w as a length-prefixed CBOR
// frame. Buffers the encoded body so the prefix can carry the exact
// length; returns the buffer to the caller's stream in one Write so a
// concurrent writer on the same stream can't interleave. A frame that will
// not encode or is over frame_maximum is refused (frame_refused) before
// anything is written.
func frame_write(w io.Writer, f *Frame) error {
	body, err := cbor.Marshal(f)
	if err != nil {
		return fmt.Errorf("%w: cbor encode failed: %v", frame_refused, err)
	}
	if len(body) > frame_maximum {
		return fmt.Errorf("%w: outbound oversized %d > %d", frame_refused, len(body), frame_maximum)
	}
	out := make([]byte, frame_length_size+len(body))
	binary.BigEndian.PutUint32(out[:frame_length_size], uint32(len(body)))
	copy(out[frame_length_size:], body)
	if _, err := w.Write(out); err != nil {
		return fmt.Errorf("frame: write failed: %w", err)
	}
	return nil
}

// frame_compress applies the chosen codec to payload. Returns the
// codec byte actually used (may downgrade to codec_none on tiny payloads
// or if zstd would inflate). Caller is responsible for ensuring the
// receiver advertised the codec in its hello.Codecs.
func frame_compress(payload []byte, want byte) (byte, []byte, error) {
	if want == codec_none || len(payload) < codec_threshold {
		return codec_none, payload, nil
	}
	switch want {
	case codec_zstd:
		out := zstd_encoder.EncodeAll(payload, make([]byte, 0, len(payload)/2))
		// Don't ship a "compressed" body that grew. The 512-byte
		// threshold catches most of these, but small structured CBOR
		// can sometimes inflate even at 512+.
		if len(out) >= len(payload) {
			return codec_none, payload, nil
		}
		return codec_zstd, out, nil
	}
	return 0, nil, fmt.Errorf("frame: unsupported codec %d", want)
}

// frame_decompress reverses frame_compress. Unknown codec → error;
// caller replies fail{Reason=unsupported}.
func frame_decompress(payload []byte, codec byte) ([]byte, error) {
	switch codec {
	case codec_none:
		return payload, nil
	case codec_zstd:
		out, err := zstd_decoder.DecodeAll(payload, make([]byte, 0, len(payload)*2))
		if err != nil {
			return nil, fmt.Errorf("frame: zstd decode failed: %w", err)
		}
		// The decoder is built with WithDecoderMaxMemory(frame_maximum), so
		// this should be unreachable; keep it so the invariant is enforced at
		// the call site too and survives a decoder-construction change.
		if len(out) > frame_maximum {
			return nil, fmt.Errorf("frame: decompressed %d > %d", len(out), frame_maximum)
		}
		return out, nil
	}
	return nil, fmt.Errorf("frame: unsupported codec %d", codec)
}

// claim_signable returns the canonical CBOR signed for a per-stream claim; any
// schema change MUST bump claim_domain. receiver and protocol must come from
// the authenticated connection, never a wire field, or the signature is
// relayable.
func claim_signable(challenge []byte, entity string, receiver string, protocol string) ([]byte, error) {
	payload := map[string]any{
		"v":        claim_domain,
		"stream":   challenge,
		"entity":   entity,
		"receiver": receiver,
		"protocol": protocol,
	}
	out, err := canonical_encoder.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("claim: canonical encode failed: %w", err)
	}
	return out, nil
}

// error_claim_unsignable is a claim for an entity this host cannot sign for:
// not its own, gone, or its key unusable. No retry changes that.
var error_claim_unsignable = errors.New("claim: entity cannot sign here")

// error_claim_unreadable is a claim whose key users.db would not give up: a
// failed read, which may succeed later.
var error_claim_unreadable = errors.New("claim: entity key unreadable")

// claim_sign signs a (challenge, entity) claim for `receiver`. An error wrapping
// error_claim_unsignable or error_claim_unreadable is about the entity; any
// other is about the stream's parameters.
func claim_sign(entity string, challenge []byte, receiver string, protocol string) ([]byte, error) {
	if entity == "" || len(challenge) != challenge_size_v2 || receiver == "" || protocol == "" {
		return nil, fmt.Errorf("claim: invalid parameters for entity %q", entity)
	}
	signable, err := claim_signable(challenge, entity, receiver, protocol)
	if err != nil {
		return nil, err
	}
	db := db_open("db/users.db")
	var found []Entity
	if err := db.scans(&found, "select private from entities where id=?", entity); err != nil {
		return nil, fmt.Errorf("%w: %q: %v", error_claim_unreadable, entity, err)
	}
	if len(found) == 0 {
		info("claim_sign entity %q not found", entity)
		return nil, fmt.Errorf("%w: %q not found", error_claim_unsignable, entity)
	}
	private := base58_decode(found[0].Private, "")
	if len(private) != ed25519.PrivateKeySize {
		warn("claim_sign entity %q invalid private key length %d", entity, len(private))
		return nil, fmt.Errorf("%w: %q has a private key of %d bytes", error_claim_unsignable, entity, len(private))
	}
	return ed25519.Sign(private, signable), nil
}

// claim_verify checks an inbound claim; the entity id IS the base58 ed25519
// public key, so no directory lookup is needed. receiver must be this host's
// own peer id and protocol the handler's own constant, or a relayed claim
// passes.
func claim_verify(entity string, challenge, signature []byte, receiver string, protocol string) error {
	if entity == "" {
		return errors.New("claim: empty entity")
	}
	if receiver == "" {
		return errors.New("claim: empty receiver")
	}
	if protocol == "" {
		return errors.New("claim: empty protocol")
	}
	if len(challenge) != challenge_size_v2 {
		return fmt.Errorf("claim: invalid challenge length %d", len(challenge))
	}
	if len(signature) != ed25519.SignatureSize {
		return fmt.Errorf("claim: invalid signature length %d", len(signature))
	}
	public := base58_decode(entity, "")
	if len(public) != ed25519.PublicKeySize {
		return fmt.Errorf("claim: invalid entity pubkey length %d", len(public))
	}
	signable, err := claim_signable(challenge, entity, receiver, protocol)
	if err != nil {
		return fmt.Errorf("claim: canonical encode failed: %w", err)
	}
	if !ed25519.Verify(public, signable, signature) {
		return errors.New("claim: signature mismatch")
	}
	return nil
}

// responder_signable returns the canonical CBOR the ANSWERING side signs to
// prove it holds the entity the opener addressed. Deliberately a domain of its
// own; any change to the field set MUST bump responder_domain.
func responder_signable(challenge []byte, entity string, opener string, protocol string) ([]byte, error) {
	payload := map[string]any{
		"v":        responder_domain,
		"stream":   challenge,
		"entity":   entity,
		"opener":   opener,
		"protocol": protocol,
	}
	out, err := canonical_encoder.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("responder: canonical encode failed: %w", err)
	}
	return out, nil
}

// responder_sign proves possession of `entity`'s key against the opener's
// challenge. Returns nil when the entity is not local or its key is missing;
// opener comes from the authenticated connection, which stops proof replay.
func responder_sign(entity string, challenge []byte, opener string, protocol string) []byte {
	if entity == "" || len(challenge) != challenge_size_v2 || opener == "" || protocol == "" {
		return nil
	}
	signable, err := responder_signable(challenge, entity, opener, protocol)
	if err != nil {
		warn("responder_sign canonical encode failed for %q: %v", entity, err)
		return nil
	}
	db := db_open("db/users.db")
	var e Entity
	if !db.scan(&e, "select private from entities where id=?", entity) {
		info("responder_sign entity %q not found", entity)
		return nil
	}
	private := base58_decode(e.Private, "")
	if len(private) != ed25519.PrivateKeySize {
		// Reachable: restore_entities inserts whatever its bundle's key
		// map held, so an entity restored without its key lands local but
		// unsignable. Warn rather than debug — the entity is unreachable
		// until an operator notices.
		warn("responder_sign entity %q invalid private key length %d", entity, len(private))
		return nil
	}
	return ed25519.Sign(private, signable)
}

// responder_verify is the opener's check that the far side holds the entity it
// addressed; the entity id IS the base58 ed25519 public key, so no directory
// lookup is needed. opener MUST be this host's own peer id.
func responder_verify(entity string, challenge, signature []byte, opener string, protocol string) error {
	if entity == "" {
		return errors.New("responder: empty entity")
	}
	if opener == "" {
		return errors.New("responder: empty opener")
	}
	if protocol == "" {
		return errors.New("responder: empty protocol")
	}
	if len(challenge) != challenge_size_v2 {
		return fmt.Errorf("responder: invalid challenge length %d", len(challenge))
	}
	if len(signature) != ed25519.SignatureSize {
		return fmt.Errorf("responder: invalid signature length %d", len(signature))
	}
	public := base58_decode(entity, "")
	if len(public) != ed25519.PublicKeySize {
		return fmt.Errorf("responder: invalid entity pubkey length %d", len(public))
	}
	signable, err := responder_signable(challenge, entity, opener, protocol)
	if err != nil {
		return fmt.Errorf("responder: canonical encode failed: %w", err)
	}
	if !ed25519.Verify(public, signable, signature) {
		return errors.New("responder: signature mismatch")
	}
	return nil
}

// frame_reject_challenge runs the rejection tests demanded by the
// hello-handshake spec: length must equal challenge_size_v2 and must
// not be all-zero. A buggy/hostile receiver sending either of these
// → sender treats it as a protocol negotiation failure.
func frame_reject_challenge(challenge []byte) error {
	if len(challenge) != challenge_size_v2 {
		return fmt.Errorf("hello: bad challenge length %d", len(challenge))
	}
	if bytes.Equal(challenge, make([]byte, challenge_size_v2)) {
		return errors.New("hello: zero challenge")
	}
	return nil
}

// codec_intersect returns the codecs both sides support. zstd is always in the
// result: both sides MUST decode it, so an empty intersection still yields
// zstd.
func codec_intersect(sender, receiver []string) []string {
	have := map[string]bool{}
	for _, c := range receiver {
		have[c] = true
	}
	out := []string{}
	for _, c := range sender {
		if have[c] {
			out = append(out, c)
		}
	}
	if !contains_string(out, "zstd") {
		out = append(out, "zstd")
	}
	return out
}

// features_intersect: same shape as codec_intersect but for capability
// flags. The intersection has no baseline — empty is the v2 default.
func features_intersect(a, b []string) []string {
	have := map[string]bool{}
	for _, f := range b {
		have[f] = true
	}
	out := []string{}
	for _, f := range a {
		if have[f] {
			out = append(out, f)
		}
	}
	return out
}

func contains_string(haystack []string, needle string) bool {
	for _, s := range haystack {
		if s == needle {
			return true
		}
	}
	return false
}

// --- Operator-tunable settings ----------------------------------------
//
// Each getter reads a [peer] setting from mochi.conf, falling back to the
// matching compile-time default.

// peer_window returns the per-peer inflight cap. Local memory bound on
// the Sender.inflight map; wire-level back-pressure rides on libp2p.
func peer_window() int { return ini_int("peer", "window", sender_window_default) }

// peer_outbox returns the per-Sender outbox channel depth.
func peer_outbox() int { return ini_int("peer", "outbox", sender_outbox_default) }

// peer_inflight_timeout returns the per-message ack timeout (seconds).
// Stale inflight entries past this are queue_failed and retried.
func peer_inflight_timeout() int {
	return ini_int("peer", "timeout", sender_inflight_timeout)
}

// peer_ping_interval_seconds is the idle-period before a Sender emits
// a ping frame. Active streams (any inbound frame within the period)
// don't ping — the receive-side activity resets the timer.
func peer_ping_interval_seconds() int {
	return ini_int("peer", "ping_interval", int(sender_ping_interval.Seconds()))
}

// peer_ping_timeout_seconds is the pong wait. No pong within this
// window → stream treated as dead and standard cleanup runs.
func peer_ping_timeout_seconds() int {
	return ini_int("peer", "ping_timeout", sender_ping_timeout)
}

// receiver_idle_timeout bounds how long an established inbound messages
// stream may sit silent. Three ping intervals: a live sender pings within one,
// so only a peer that has genuinely stopped talking trips it.
func receiver_idle_timeout() time.Duration {
	return time.Duration(3*peer_ping_interval_seconds()) * time.Second
}

// peer_worker_idle_seconds is the no-activity window after which an
// idle (user, app) worker is reaped. Active workers stay alive.
func peer_worker_idle_seconds() int {
	return ini_int("peer", "worker_idle", worker_idle_default)
}

// peer_worker_inbox is the per-(user, app) channel depth. Smaller =
// back-pressure propagates into libp2p faster; larger = more memory
// and more head-of-line tolerance.
func peer_worker_inbox() int {
	return ini_int("peer", "worker_inbox", worker_inbox_default)
}

// peer_rate is the per-Sender outbound message rate cap in messages/second.
// Default 0 (unlimited): the inflight cap (peer_window) is the back-pressure.
func peer_rate() int { return ini_int("peer", "rate", 0) }

// envelope_target_valid bounds the To field, which envelope_valid does not
// see. Unchecked it reaches user_owning_entity and entity_by_any as an SQL
// parameter once per frame.
func envelope_target_valid(to string) bool {
	return to == "" || valid(to, "entity") || valid(to, "fingerprint")
}

// envelope_valid runs the addressing checks shared by every inbound path.
// Frame.Service and Frame.ID become peer-chosen keys in maps that outlive the
// stream, so both must be bounded; the sending app and the services it says it
// handles reach Event.route, the logs, the handler's headers and stored rows.
// Empty is allowed; only malformed is rejected.
func envelope_valid(from, service, event, id, app string, services []string) bool {
	if from != "" && !valid(from, "entity") {
		return false
	}
	if service != "" && !valid(service, "constant") {
		return false
	}
	if event != "" && !valid(event, "constant") {
		return false
	}
	if id != "" && len(id) > id_length_maximum {
		return false
	}
	if app != "" && !valid(app, "constant") {
		return false
	}
	if len(services) > services_maximum {
		return false
	}
	for _, offered := range services {
		if offered != "" && !valid(offered, "constant") {
			return false
		}
	}
	return true
}
