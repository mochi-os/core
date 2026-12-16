// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: Apache-2.0

package pack

import (
	"bytes"
	"io"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/format/packfile"
	"github.com/go-git/go-git/v5/storage/memory"
)

// cycle_storer holds objects whole, and hands some back as stored deltas,
// as a repository's packs do when the encoder reuses them.
type cycle_storer struct {
	*memory.Storage
	deltas map[plumbing.Hash]plumbing.EncodedObject
}

func (s *cycle_storer) DeltaObject(kind plumbing.ObjectType, hash plumbing.Hash) (plumbing.EncodedObject, error) {
	if delta, found := s.deltas[hash]; found {
		return delta, nil
	}
	return s.EncodedObject(kind, hash)
}

// cycle_delta is a stored delta: the delta's own bytes, and the object it
// rebuilds from its base.
type cycle_delta struct {
	plumbing.EncodedObject
	base   plumbing.Hash
	actual plumbing.Hash
	size   int64
}

func (d *cycle_delta) BaseHash() plumbing.Hash   { return d.base }
func (d *cycle_delta) ActualHash() plumbing.Hash { return d.actual }
func (d *cycle_delta) ActualSize() int64         { return d.size }

func cycle_blob(t *testing.T, store *memory.Storage, contents string) plumbing.EncodedObject {
	t.Helper()
	blob := store.NewEncodedObject()
	blob.SetType(plumbing.BlobObject)
	writer, err := blob.Writer()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(writer, contents); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	if _, err := store.SetEncodedObject(blob); err != nil {
		t.Fatal(err)
	}
	return blob
}

// cycle_stored is target as a store holds it: a delta against base.
func cycle_stored(t *testing.T, base, target plumbing.EncodedObject) plumbing.EncodedObject {
	t.Helper()
	delta, err := GetDelta(base, target)
	if err != nil {
		t.Fatal(err)
	}
	return &cycle_delta{EncodedObject: delta, base: base.Hash(), actual: target.Hash(), size: target.Size()}
}

// cycle_encode packs these objects with deltas reused, and checks that the
// pack it writes gives every object back as it was.
func cycle_encode(t *testing.T, store *cycle_storer, objects ...plumbing.EncodedObject) {
	t.Helper()
	// A cycle followed for ever ends in a stack overflow, which no test can
	// catch: keep the stack small, so a regression dies at once rather than
	// after a gigabyte.
	defer debug.SetMaxStack(debug.SetMaxStack(16 << 20))

	var hashes []plumbing.Hash
	for _, object := range objects {
		hashes = append(hashes, object.Hash())
	}
	var buffer bytes.Buffer
	if _, err := NewEncoder(&buffer, store, false).Encode(hashes, 10); err != nil {
		t.Fatalf("encode: %v", err)
	}

	read := memory.NewStorage()
	parser, err := packfile.NewParserWithStorage(packfile.NewScanner(bytes.NewReader(buffer.Bytes())), read)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parser.Parse(); err != nil {
		t.Fatalf("the pack written does not parse: %v", err)
	}
	for _, object := range objects {
		got, err := read.EncodedObject(plumbing.AnyObject, object.Hash())
		if err != nil {
			t.Errorf("object %s is not in the pack: %v", object.Hash(), err)
			continue
		}
		if got.Size() != object.Size() || got.Type() != object.Type() {
			t.Errorf("object %s came back as %s of %d bytes, want %s of %d", object.Hash(), got.Type(), got.Size(), object.Type(), object.Size())
		}
	}
}

// cycle_chains fixes the reused deltas of these objects, as the encoder does
// before its own search, and fails if any base chain loops back on itself.
// The encoder writes a looping chain's object whole, but a chain the fixing
// left looping is a cycle it failed to break.
func cycle_chains(t *testing.T, store *cycle_storer, objects ...plumbing.EncodedObject) {
	t.Helper()
	defer debug.SetMaxStack(debug.SetMaxStack(16 << 20))
	var hashes []plumbing.Hash
	for _, object := range objects {
		hashes = append(hashes, object.Hash())
	}
	fixed, err := newDeltaSelector(store).objectsToPack(hashes, 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, object := range fixed {
		step := object
		for i := 0; step != nil; i++ {
			if i > len(fixed) {
				t.Errorf("the base chain of %s loops", object.Hash())
				break
			}
			step = step.Base
		}
	}
}

// An object held in two packs is read from whichever the store finds first,
// so one read can give A as a delta of B and the next B as a delta of A. The
// chain must be broken, not followed: following it overflowed the stack,
// which no recover catches, and killed the server on every clone.
func TestEncodeBreaksADeltaCycle(t *testing.T) {
	store := &cycle_storer{Storage: memory.NewStorage(), deltas: map[plumbing.Hash]plumbing.EncodedObject{}}
	text := strings.Repeat("a line of a file that changes a little between versions\n", 200)
	a := cycle_blob(t, store.Storage, text+"the first ending\n")
	b := cycle_blob(t, store.Storage, text+"the second ending\n")
	store.deltas[a.Hash()] = cycle_stored(t, b, a)
	store.deltas[b.Hash()] = cycle_stored(t, a, b)

	cycle_chains(t, store, a, b)
	cycle_chains(t, store, b, a)
	cycle_encode(t, store, a, b)
	cycle_encode(t, store, b, a)
}

// A longer cycle, through a third object, is broken the same way.
func TestEncodeBreaksALongerDeltaCycle(t *testing.T) {
	store := &cycle_storer{Storage: memory.NewStorage(), deltas: map[plumbing.Hash]plumbing.EncodedObject{}}
	text := strings.Repeat("a line of a file that changes a little between versions\n", 200)
	a := cycle_blob(t, store.Storage, text+"one\n")
	b := cycle_blob(t, store.Storage, text+"two\n")
	c := cycle_blob(t, store.Storage, text+"three\n")
	store.deltas[a.Hash()] = cycle_stored(t, b, a)
	store.deltas[b.Hash()] = cycle_stored(t, c, b)
	store.deltas[c.Hash()] = cycle_stored(t, a, c)

	cycle_chains(t, store, a, b, c)
	cycle_encode(t, store, a, b, c)
}

// A delta naming itself as its base is the shortest cycle.
func TestEncodeBreaksADeltaOnItself(t *testing.T) {
	store := &cycle_storer{Storage: memory.NewStorage(), deltas: map[plumbing.Hash]plumbing.EncodedObject{}}
	a := cycle_blob(t, store.Storage, strings.Repeat("a line\n", 200))
	store.deltas[a.Hash()] = cycle_stored(t, a, a)

	cycle_chains(t, store, a)
	cycle_encode(t, store, a)
}

// Control: a chain without a cycle keeps its reused deltas, whatever order
// its objects come in. c is a delta of a, which is a delta of b; a's chain is
// fixed first, so a mark left on it would read as a cycle when c reaches it.
func TestEncodeKeepsReusedDeltas(t *testing.T) {
	store := &cycle_storer{Storage: memory.NewStorage(), deltas: map[plumbing.Hash]plumbing.EncodedObject{}}
	text := strings.Repeat("a line of a file that changes a little between versions\n", 200)
	a := cycle_blob(t, store.Storage, text+"one\n")
	b := cycle_blob(t, store.Storage, text+"two\n")
	c := cycle_blob(t, store.Storage, text+"three\n")
	store.deltas[a.Hash()] = cycle_stored(t, b, a)
	store.deltas[c.Hash()] = cycle_stored(t, a, c)

	objects, err := newDeltaSelector(store).ObjectsToPack([]plumbing.Hash{a.Hash(), c.Hash(), b.Hash()}, 10)
	if err != nil {
		t.Fatal(err)
	}
	bases := map[plumbing.Hash]plumbing.Hash{}
	for _, object := range objects {
		if object.Base != nil {
			bases[object.Hash()] = object.Base.Hash()
		}
	}
	if bases[a.Hash()] != b.Hash() || bases[c.Hash()] != a.Hash() {
		t.Errorf("the stored deltas were not all reused: bases %v, want %s on %s and %s on %s", bases, a.Hash(), b.Hash(), c.Hash(), a.Hash())
	}
	cycle_encode(t, store, a, c, b)
}

// related_deltas encodes objects with nothing stored whole searched, so only
// what Related decides is, and answers how many go as deltas, having checked
// the pack gives every object back.
func related_deltas(t *testing.T, store *cycle_storer, related bool, objects ...plumbing.EncodedObject) int {
	t.Helper()
	var hashes []plumbing.Hash
	for _, object := range objects {
		hashes = append(hashes, object.Hash())
	}
	var buffer bytes.Buffer
	encoder := NewEncoder(&buffer, store, false)
	encoder.Search = func(plumbing.Hash) bool { return false }
	encoder.Related = related
	if _, err := encoder.Encode(hashes, 10); err != nil {
		t.Fatalf("encode: %v", err)
	}

	scanner := packfile.NewScanner(bytes.NewReader(buffer.Bytes()))
	_, count, err := scanner.Header()
	if err != nil {
		t.Fatal(err)
	}
	deltas := 0
	for range count {
		header, err := scanner.NextObjectHeader()
		if err != nil {
			t.Fatal(err)
		}
		if header.Type == plumbing.OFSDeltaObject || header.Type == plumbing.REFDeltaObject {
			deltas++
		}
		if _, _, err := scanner.NextObject(io.Discard); err != nil {
			t.Fatal(err)
		}
	}
	read := memory.NewStorage()
	parser, err := packfile.NewParserWithStorage(packfile.NewScanner(bytes.NewReader(buffer.Bytes())), read)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parser.Parse(); err != nil {
		t.Fatalf("the pack written does not parse: %v", err)
	}
	for _, object := range objects {
		if got, err := read.EncodedObject(plumbing.AnyObject, object.Hash()); err != nil || got.Size() != object.Size() {
			t.Errorf("object %s did not come back whole from the pack", object.Hash())
		}
	}
	return deltas
}

// A shallow clone sends nearly every file without the older version it is
// stored against, and searching each for another base, against a window of
// unrelated files, took most of the clone and found almost nothing. With
// Related, one is searched only when another object of the pack was stored
// against the same base: another version of its file, which the search finds.
func TestEncodeSearchesABaselessDeltaOnlyBesideItsRelative(t *testing.T) {
	store := &cycle_storer{Storage: memory.NewStorage(), deltas: map[plumbing.Hash]plumbing.EncodedObject{}}
	text := strings.Repeat("a line of a file that changes a little between versions\n", 200)
	old := cycle_blob(t, store.Storage, text+"old\n")
	current := cycle_blob(t, store.Storage, text+"current\n")
	newer := cycle_blob(t, store.Storage, text+"newer\n")
	copied := cycle_blob(t, store.Storage, text+"copied elsewhere\n")
	store.deltas[current.Hash()] = cycle_stored(t, old, current)
	store.deltas[newer.Hash()] = cycle_stored(t, old, newer)

	if deltas := related_deltas(t, store, true, current, copied); deltas != 0 {
		t.Errorf("THE POINT: alone without its base, an object was searched and sent as one of %d deltas", deltas)
	}
	if deltas := related_deltas(t, store, true, current, newer, copied); deltas == 0 {
		t.Errorf("THE POINT: two objects stored against one base the pack does not carry were not searched against each other")
	}
	if deltas := related_deltas(t, store, false, current, copied); deltas != 1 {
		t.Errorf("without Related, an object without its base went as %d deltas, want 1: it is searched, as a repack needs", deltas)
	}
}

// panic_storer is a cycle_storer whose read of one object whole panics.
type panic_storer struct {
	*cycle_storer
	fault plumbing.Hash
}

func (s *panic_storer) EncodedObject(kind plumbing.ObjectType, hash plumbing.Hash) (plumbing.EncodedObject, error) {
	if hash == s.fault {
		panic("cannot read " + hash.String())
	}
	return s.cycle_storer.EncodedObject(kind, hash)
}

// The delta search runs a goroutine per object type, and a panic in one -
// the encoder panics on states it does not expect, in packs a pusher sent -
// ended the server: no caller's recover sees another goroutine's panic. It
// is the search's error.
func TestEncodeReturnsASearchPanic(t *testing.T) {
	store := &cycle_storer{Storage: memory.NewStorage(), deltas: map[plumbing.Hash]plumbing.EncodedObject{}}
	text := strings.Repeat("a line of a file that changes a little between versions\n", 200)
	base := cycle_blob(t, store.Storage, text+"base\n")
	stored := cycle_blob(t, store.Storage, text+"stored against the base, and longer\n")
	target := cycle_blob(t, store.Storage, text+"t\n")
	store.deltas[stored.Hash()] = cycle_stored(t, base, stored)

	var buffer bytes.Buffer
	encoder := NewEncoder(&buffer, &panic_storer{cycle_storer: store, fault: stored.Hash()}, false)
	_, err := encoder.Encode([]plumbing.Hash{base.Hash(), stored.Hash(), target.Hash()}, 10)
	if err == nil || !strings.Contains(err.Error(), "delta search failed") {
		t.Errorf("THE POINT: a panic in the delta search answered %v, want it as the search's error", err)
	}
}

// The delta search read an object and every base it was tried against whole,
// with an index of the base beside them, whatever their size: two versions of
// a large file cost a fetch or a repack several times their size. One over
// Maximum is neither searched nor offered as a base.
func TestEncodeSearchesNoObjectOverTheMaximum(t *testing.T) {
	store := memory.NewStorage()
	text := strings.Repeat("a line of a file that changes a little between versions\n", 200)
	one := cycle_blob(t, store, text+"one\n")
	other := cycle_blob(t, store, text+"other\n")
	deltas := func(maximum int64) int {
		var buffer bytes.Buffer
		encoder := NewEncoder(&buffer, store, false)
		encoder.Maximum = maximum
		if _, err := encoder.Encode([]plumbing.Hash{one.Hash(), other.Hash()}, 10); err != nil {
			t.Fatalf("encode: %v", err)
		}
		scanner := packfile.NewScanner(bytes.NewReader(buffer.Bytes()))
		_, count, err := scanner.Header()
		if err != nil {
			t.Fatal(err)
		}
		found := 0
		for range count {
			header, err := scanner.NextObjectHeader()
			if err != nil {
				t.Fatal(err)
			}
			if header.Type == plumbing.OFSDeltaObject || header.Type == plumbing.REFDeltaObject {
				found++
			}
			if _, _, err := scanner.NextObject(io.Discard); err != nil {
				t.Fatal(err)
			}
		}
		return found
	}

	if found := deltas(0); found != 1 {
		t.Fatalf("CONTROL: two versions of a file with no maximum went as %d deltas, want 1", found)
	}
	if found := deltas(one.Size() - 1); found != 0 {
		t.Errorf("THE POINT: objects over the maximum were searched, and %d went as deltas", found)
	}
	// At one's own size one is searched and other, two bytes longer and
	// sorted before it, is its only base, over the maximum.
	if other.Size() != one.Size()+2 {
		t.Fatalf("CONTROL: other is %d bytes and one %d, want other two longer", other.Size(), one.Size())
	}
	if found := deltas(one.Size()); found != 0 {
		t.Errorf("THE POINT: a base over the maximum was offered to a target under it: %d deltas", found)
	}
	if found := deltas(one.Size() + 100); found != 1 {
		t.Errorf("objects under the maximum went as %d deltas, want 1", found)
	}
}
