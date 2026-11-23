// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Tests that a variant render is bounded by the bytes its source decodes to,
// not by its pixel count alone, and that turning an image upright copies the
// variant rather than the source.

package main

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// image_header_write writes a PNG holding only its signature and header: the
// dimensions and depth DecodeConfig reads, and no pixels to decode. A render
// that gets past the caps fails to decode it, with an error.
func image_header_write(t *testing.T, dir string, width int, height int, depth byte, kind byte) string {
	t.Helper()
	header := make([]byte, 13)
	binary.BigEndian.PutUint32(header[0:], uint32(width))
	binary.BigEndian.PutUint32(header[4:], uint32(height))
	header[8], header[9] = depth, kind
	var buffer bytes.Buffer
	buffer.WriteString("\x89PNG\r\n\x1a\n")
	binary.Write(&buffer, binary.BigEndian, uint32(len(header)))
	chunk := append([]byte("IHDR"), header...)
	buffer.Write(chunk)
	binary.Write(&buffer, binary.BigEndian, crc32.ChecksumIEEE(chunk))
	path := filepath.Join(dir, "header.png")
	if err := os.WriteFile(path, buffer.Bytes(), 0644); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestImagePixelBytes: each colour model is priced at the image type its
// decoder returns, the 16-bit ones at eight bytes.
func TestImagePixelBytes(t *testing.T) {
	cases := []struct {
		model color.Model
		bytes int64
	}{
		{color.GrayModel, 1},
		{color.Gray16Model, 2},
		{color.YCbCrModel, 3},
		{color.NRGBAModel, 4},
		{color.RGBA64Model, 8},
		{color.NRGBA64Model, 8},
		{color.Palette{color.Black, color.White}, 1},
		{nil, 8},
	}
	for _, test := range cases {
		if got := image_pixel_bytes(test.model); got != test.bytes {
			t.Errorf("image_pixel_bytes(%T) = %d, want %d", test.model, got, test.bytes)
		}
	}
	// The resize converts a YCbCr image to a full-size copy of its own first.
	if got := image_decoded_bytes(image.Config{ColorModel: color.YCbCrModel, Width: 10, Height: 10}); got != 600 {
		t.Errorf("a 100 pixel YCbCr image is priced at %d bytes, want 600 with the resize's copy", got)
	}
	if got := image_decoded_bytes(image.Config{ColorModel: color.NRGBA64Model, Width: 10, Height: 10}); got != 800 {
		t.Errorf("a 100 pixel 16-bit image is priced at %d bytes, want 800", got)
	}
	// What a 16-bit PNG really reports, read from a header.
	config, _, err := image.DecodeConfig(bytes.NewReader(func() []byte {
		var buffer bytes.Buffer
		png.Encode(&buffer, image.NewNRGBA64(image.Rect(0, 0, 2, 2)))
		return buffer.Bytes()
	}()))
	if err != nil || image_pixel_bytes(config.ColorModel) != 8 {
		t.Errorf("a 16-bit PNG's model %T is priced at %d bytes, want 8 (%v)", config.ColorModel, image_pixel_bytes(config.ColorModel), err)
	}
}

// TestVariantRenderRefusesWhatDecodesTooLarge: a 16-bit image under the pixel
// cap whose pixels would decode past the decoded cap is refused before it is
// decoded; the same dimensions at eight bits are not.
func TestVariantRenderRefusesWhatDecodesTooLarge(t *testing.T) {
	// 7,100 x 7,100 is 50.4 million pixels: half the pixel cap, 403 MB at 16
	// bits a channel and 202 MB at eight.
	const side = 7100
	if side*side > image_decode_pixels_maximum || side*side*8 <= image_decode_bytes_maximum {
		t.Fatalf("CONTROL: %d pixels a side no longer sits between the caps", side)
	}
	dir := t.TempDir()
	wide := image_header_write(t, dir, side, side, 16, 6)
	thumb, err := variant_render(wide, "thumbnail", filepath.Join(dir, "out.png"))
	if err != nil || thumb != "" {
		t.Errorf("THE POINT: a 16-bit image decoding to %d bytes was decoded (%q, %v), want refused", side*side*8, thumb, err)
	}
	narrow := image_header_write(t, dir, side, side, 8, 6)
	if _, err := variant_render(narrow, "thumbnail", filepath.Join(dir, "out.png")); err == nil {
		t.Error("CONTROL: the eight-bit header was refused too, so the cap is not the decoded size")
	}
}

// image_exif_jpeg encodes picture as a JPEG carrying an EXIF orientation.
func image_exif_jpeg(t *testing.T, picture image.Image, orientation uint16) []byte {
	t.Helper()
	var encoded bytes.Buffer
	if err := jpeg.Encode(&encoded, picture, &jpeg.Options{Quality: 90}); err != nil {
		t.Fatal(err)
	}
	// TIFF, little-endian: one IFD holding one SHORT, the orientation.
	tiff := []byte{'I', 'I', 0x2a, 0, 8, 0, 0, 0, 1, 0, 0x12, 0x01, 3, 0, 1, 0, 0, 0, byte(orientation), byte(orientation >> 8), 0, 0, 0, 0, 0, 0}
	segment := append([]byte("Exif\x00\x00"), tiff...)
	var out bytes.Buffer
	out.Write([]byte{0xff, 0xd8, 0xff, 0xe1})
	binary.Write(&out, binary.BigEndian, uint16(len(segment)+2))
	out.Write(segment)
	out.Write(encoded.Bytes()[2:])
	return out.Bytes()
}

// TestVariantRenderTurnsTheVariantUpright: an EXIF-rotated photograph's variant
// stands upright, and the turn copies the variant, not the source: rendering a
// six-megapixel grey photograph allocates less than one full-size colour copy
// of it.
func TestVariantRenderTurnsTheVariantUpright(t *testing.T) {
	dir := t.TempDir()
	const width, height = 3000, 2000
	// Stored on its side: the left half dark, the right half light. Turned 90
	// degrees clockwise, as orientation 6 says, the dark half is on top.
	grey := image.NewGray(image.Rect(0, 0, width, height))
	for y := 0; y < height; y++ {
		for x := 0; x < width; x++ {
			if x >= width/2 {
				grey.Pix[y*grey.Stride+x] = 230
			} else {
				grey.Pix[y*grey.Stride+x] = 20
			}
		}
	}
	source := filepath.Join(dir, "photo.jpg")
	if err := os.WriteFile(source, image_exif_jpeg(t, grey, 6), 0644); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "out.jpg")

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	thumb, err := variant_render(source, "thumbnail", out)
	runtime.ReadMemStats(&after)
	if err != nil || thumb != out {
		t.Fatalf("render = %q, %v", thumb, err)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated >= width*height*4 {
		t.Errorf("THE POINT: the render allocated %d bytes, a full-size copy for the turn (%d)", allocated, width*height*4)
	}

	file, err := os.Open(out)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	variant, err := jpeg.Decode(file)
	if err != nil {
		t.Fatal(err)
	}
	bounds := variant.Bounds()
	if bounds.Dx() >= bounds.Dy() || bounds.Dy() != thumbnail_size {
		t.Fatalf("variant is %dx%d, want upright, %d high", bounds.Dx(), bounds.Dy(), thumbnail_size)
	}
	top, _, _, _ := variant.At(bounds.Dx()/2, bounds.Dy()/8).RGBA()
	bottom, _, _, _ := variant.At(bounds.Dx()/2, bounds.Dy()*7/8).RGBA()
	if top >= bottom {
		t.Errorf("variant's top is %d and bottom %d, want the dark half on top", top>>8, bottom>>8)
	}
}
