// Copied from go-git v5.19.2's plumbing/format/packfile/encoder.go. Copyright
// 2018 Sourced Technologies, S.L.; licensed under the Apache License 2.0 in
// LICENSE beside this file.
//
// Changed for Mochi: Names, Search, Related, Maximum and Stop, handed to the
// delta selector, and Reuse, which copies an entry as a pack on disk stores it.
//
// SPDX-License-Identifier: Apache-2.0

package pack

import (
	"compress/zlib"
	"errors"
	"fmt"
	"io"

	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/hash"
	"github.com/go-git/go-git/v5/plumbing/storer"
	"github.com/go-git/go-git/v5/utils/binary"
	"github.com/go-git/go-git/v5/utils/ioutil"
)

// Encoder gets the data from the storage and write it into the writer in PACK
// format
type Encoder struct {
	// Changed for Mochi: Names holds a hash of each object's path, from
	// git's pack_name_hash, so that versions of one file meet in the delta
	// window; an object without one sorts by type and size alone. Search
	// reports whether to look for a delta base for an object stored whole;
	// nil looks for every one. An object stored as a delta whose base is in
	// the pack is always sent as it is stored.
	Names  map[plumbing.Hash]uint32
	Search func(plumbing.Hash) bool

	// Changed for Mochi: Related limits the search for another delta base,
	// for an object stored as a delta against a base the pack does not
	// carry, to one whose base another object of the pack was stored
	// against too: another version of the same file, which the search can
	// find. The rest go whole. Without it every such object is searched, as
	// a repack must, since the pack it writes is kept.
	Related bool

	// Changed for Mochi: Reuse answers how a pack on disk stores an object,
	// when it does. An object written as it is stored - whole when stored
	// whole, or a delta against the same base - has its compressed bytes
	// copied rather than inflated and deflated again; only a delta's offset
	// to its base is written afresh. nil encodes every object.
	Reuse func(plumbing.Hash) (Entry, bool)

	// Changed for Mochi: Maximum is the largest object the delta search
	// reads, as git's core.bigFileThreshold is: one larger is neither
	// searched for a base nor offered as one, and goes as it is stored or
	// whole. The search holds an object and each base it is tried against in
	// memory, with an index of the base. 0 searches every object.
	Maximum int64

	// Changed for Mochi: Stop, asked before each object the selector reads
	// or searches and each the pack writes, ends Encode with ErrStopped when
	// it answers true: a pack nobody will keep, such as a repack of a
	// repository being deleted, stops without writing the rest. nil never
	// stops.
	Stop func() bool

	selector *deltaSelector
	w        *offsetWriter
	zw       *zlib.Writer
	hasher   plumbing.Hasher

	useRefDeltas bool
}

// Changed for Mochi: ErrStopped is Encode's error when Stop answered true.
var ErrStopped = errors.New("pack encoding stopped")

// Changed for Mochi: Entry is an object as a pack on disk stores it.
type Entry struct {
	Type plumbing.ObjectType // the entry's own type: the object's, or a delta type
	Size int64               // the size its header gives: the object's, or the delta's
	Base plumbing.Hash       // the base a delta entry names
	// Open answers the entry's compressed bytes, those after its header,
	// having checked them against what the pack's index records. An error
	// leaves the object to be encoded afresh.
	Open func() (io.Reader, error)
}

// NewEncoder creates a new packfile encoder using a specific Writer and
// EncodedObjectStorer. By default deltas used to generate the packfile will be
// OFSDeltaObject. To use Reference deltas, set useRefDeltas to true.
func NewEncoder(w io.Writer, s storer.EncodedObjectStorer, useRefDeltas bool) *Encoder {
	h := plumbing.Hasher{
		Hash: hash.New(hash.CryptoType),
	}
	mw := io.MultiWriter(w, h)
	ow := newOffsetWriter(mw)
	zw := zlib.NewWriter(mw)
	return &Encoder{
		selector:     newDeltaSelector(s),
		w:            ow,
		zw:           zw,
		hasher:       h,
		useRefDeltas: useRefDeltas,
	}
}

// Encode creates a packfile containing all the objects referenced in
// hashes and writes it to the writer in the Encoder.  `packWindow`
// specifies the size of the sliding window used to compare objects
// for delta compression; 0 turns off delta compression entirely.
func (e *Encoder) Encode(
	hashes []plumbing.Hash,
	packWindow uint,
) (plumbing.Hash, error) {
	e.selector.names = e.Names
	e.selector.search = e.Search
	e.selector.related = e.Related
	e.selector.maximum = e.Maximum
	e.selector.stop = e.Stop
	objects, err := e.selector.ObjectsToPack(hashes, packWindow)
	if err != nil {
		return plumbing.ZeroHash, err
	}

	return e.encode(objects)
}

func (e *Encoder) encode(objects []*ObjectToPack) (plumbing.Hash, error) {
	if err := e.head(len(objects)); err != nil {
		return plumbing.ZeroHash, err
	}

	for _, o := range objects {
		if e.selector.stopped() {
			return plumbing.ZeroHash, ErrStopped
		}
		if err := e.entry(o); err != nil {
			return plumbing.ZeroHash, err
		}
	}

	return e.footer()
}

func (e *Encoder) head(numEntries int) error {
	return binary.Write(
		e.w,
		signature,
		int32(VersionSupported),
		int32(numEntries),
	)
}

func (e *Encoder) entry(o *ObjectToPack) (err error) {
	if o.WantWrite() {
		// A cycle exists in this delta chain. This should only occur if a
		// selected object representation disappeared during writing
		// (for example due to a concurrent repack) and a different base
		// was chosen, forcing a cycle. Select something other than a
		// delta, and write this object.
		e.selector.restoreOriginal(o)
		o.BackToOriginal()
	}

	if o.IsWritten() {
		return nil
	}

	o.MarkWantWrite()

	if err := e.writeBaseIfDelta(o); err != nil {
		return err
	}

	// We need to check if we already write that object due a cyclic delta chain
	if o.IsWritten() {
		return nil
	}

	o.Offset = e.w.Offset()

	// Changed for Mochi: an object written as it is stored is copied.
	if reused, err := e.reuse(o); reused || err != nil {
		return err
	}

	if o.IsDelta() {
		if err := e.writeDeltaHeader(o, o.Object.Size()); err != nil {
			return err
		}
	} else {
		if err := e.entryHead(o.Type(), o.Size()); err != nil {
			return err
		}
	}

	e.zw.Reset(e.w)

	defer ioutil.CheckClose(e.zw, &err)

	or, err := o.Object.Reader()
	if err != nil {
		return err
	}

	defer ioutil.CheckClose(or, &err)

	_, err = io.Copy(e.zw, or)
	return err
}

// Changed for Mochi: reuse writes o as Reuse says a pack stores it, when that
// is how o is to be written, and answers whether it did. Any delta from the
// same base to the same object serves, so a stored delta stands in for one the
// search found against that base. Nothing is written until the stored bytes
// have been checked.
func (e *Encoder) reuse(o *ObjectToPack) (bool, error) {
	if e.Reuse == nil {
		return false, nil
	}
	stored, ok := e.Reuse(o.Hash())
	if !ok {
		return false, nil
	}
	if o.IsDelta() {
		if !stored.Type.IsDelta() || stored.Base != o.Base.Hash() {
			return false, nil
		}
	} else if stored.Type != o.Type() || stored.Size != o.Size() {
		return false, nil
	}
	data, err := stored.Open()
	if err != nil {
		return false, nil
	}
	if o.IsDelta() {
		err = e.writeDeltaHeader(o, stored.Size)
	} else {
		err = e.entryHead(stored.Type, stored.Size)
	}
	if err != nil {
		return true, err
	}
	_, err = io.Copy(e.w, data)
	return true, err
}

func (e *Encoder) writeBaseIfDelta(o *ObjectToPack) error {
	if o.IsDelta() && !o.Base.IsWritten() {
		// We must write base first
		return e.entry(o.Base)
	}

	return nil
}

// Changed for Mochi: size is the delta's, given rather than read from
// o.Object, since a copied delta's is the stored one's.
func (e *Encoder) writeDeltaHeader(o *ObjectToPack, size int64) error {
	// Write offset deltas by default
	t := plumbing.OFSDeltaObject
	if e.useRefDeltas {
		t = plumbing.REFDeltaObject
	}

	if err := e.entryHead(t, size); err != nil {
		return err
	}

	if e.useRefDeltas {
		return e.writeRefDeltaHeader(o.Base.Hash())
	} else {
		return e.writeOfsDeltaHeader(o)
	}
}

func (e *Encoder) writeRefDeltaHeader(base plumbing.Hash) error {
	return binary.Write(e.w, base)
}

func (e *Encoder) writeOfsDeltaHeader(o *ObjectToPack) error {
	// for OFS_DELTA, offset of the base is interpreted as negative offset
	// relative to the type-byte of the header of the ofs-delta entry.
	relativeOffset := o.Offset - o.Base.Offset
	if relativeOffset <= 0 {
		return fmt.Errorf("bad offset for OFS_DELTA entry: %d", relativeOffset)
	}

	return binary.WriteVariableWidthInt(e.w, relativeOffset)
}

func (e *Encoder) entryHead(typeNum plumbing.ObjectType, size int64) error {
	t := int64(typeNum)
	header := []byte{}
	c := (t << firstLengthBits) | (size & maskFirstLength)
	size >>= firstLengthBits
	for {
		if size == 0 {
			break
		}
		header = append(header, byte(c|maskContinue))
		c = size & int64(maskLength)
		size >>= lengthBits
	}

	header = append(header, byte(c))
	_, err := e.w.Write(header)

	return err
}

func (e *Encoder) footer() (plumbing.Hash, error) {
	h := e.hasher.Sum()
	return h, binary.Write(e.w, h)
}

type offsetWriter struct {
	w      io.Writer
	offset int64
}

func newOffsetWriter(w io.Writer) *offsetWriter {
	return &offsetWriter{w: w}
}

func (ow *offsetWriter) Write(p []byte) (n int, err error) {
	n, err = ow.w.Write(p)
	ow.offset += int64(n)
	return n, err
}

func (ow *offsetWriter) Offset() int64 {
	return ow.offset
}
