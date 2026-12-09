package ring_test

import (
	"path"
	"strings"
	"testing"
	"unsafe"

	"github.com/twharmon/ring"
)

func TestStrSizes(t *testing.T) {
	if got := unsafe.Sizeof(ring.Str16{}); got != 16 {
		t.Fatalf("Str16 size: want 16; got %d", got)
	}
	if got := unsafe.Sizeof(ring.Str32{}); got != 32 {
		t.Fatalf("Str32 size: want 32; got %d", got)
	}
	if got := unsafe.Sizeof(ring.Str64{}); got != 64 {
		t.Fatalf("Str64 size: want 64; got %d", got)
	}
	if got := unsafe.Sizeof(ring.Str128{}); got != 128 {
		t.Fatalf("Str128 size: want 128; got %d", got)
	}
	if got := unsafe.Sizeof(ring.Str256{}); got != 256 {
		t.Fatalf("Str256 size: want 256; got %d", got)
	}
	if got := unsafe.Sizeof(ring.Str512{}); got != 512 {
		t.Fatalf("Str512 size: want 512; got %d", got)
	}
	if got := unsafe.Sizeof(ring.Str1024{}); got != 1024 {
		t.Fatalf("Str1024 size: want 1024; got %d", got)
	}
}

func TestStr512(t *testing.T) {
	empty := ring.MakeStr512("")
	if empty.String() != "" || !empty.Equal("") || empty.Equal("a") {
		t.Fatalf("unexpected empty Str512: %q", empty.String())
	}

	exact := strings.Repeat("a", 510)
	s := ring.MakeStr512(exact)
	if s.String() != exact {
		t.Fatalf("want len %d; got %d", len(exact), len(s.String()))
	}
	if !s.Equal(exact) {
		t.Fatalf("expected Equal to return true for exact string")
	}
	if s.Equal(exact[:509] + "b") {
		t.Fatalf("expected Equal to return false for mismatched byte")
	}
	if s.Equal(exact + "a") {
		t.Fatalf("expected Equal to return false for longer target")
	}

	over := exact + "xyz"
	trunc := ring.MakeStr512(over)
	if trunc.String() != exact || !trunc.Equal(exact) || trunc.Equal(over) {
		t.Fatalf("expected truncation to 510 bytes; got len %d", len(trunc.String()))
	}
}

func TestStr1024(t *testing.T) {
	empty := ring.MakeStr1024("")
	if empty.String() != "" || !empty.Equal("") || empty.Equal("a") {
		t.Fatalf("unexpected empty Str1024: %q", empty.String())
	}

	exact := strings.Repeat("b", 1022)
	s := ring.MakeStr1024(exact)
	if s.String() != exact {
		t.Fatalf("want len %d; got %d", len(exact), len(s.String()))
	}
	if !s.Equal(exact) {
		t.Fatalf("expected Equal to return true for exact string")
	}
	if s.Equal(exact[:1021] + "c") {
		t.Fatalf("expected Equal to return false for mismatched byte")
	}
	if s.Equal(exact + "b") {
		t.Fatalf("expected Equal to return false for longer target")
	}

	over := exact + "xyz"
	trunc := ring.MakeStr1024(over)
	if trunc.String() != exact || !trunc.Equal(exact) || trunc.Equal(over) {
		t.Fatalf("expected truncation to 1022 bytes; got len %d", len(trunc.String()))
	}
}

func TestStr512And1024InDB(t *testing.T) {
	type Entry struct {
		Short ring.Str512
		Long  ring.Str1024
	}
	dbPath := path.Join(t.TempDir(), "strings.db")
	db, err := ring.Open[Entry](dbPath, ring.Records(16))
	if err != nil {
		t.Fatalf("open: %s", err)
	}

	wantShort := strings.Repeat("s", 510)
	wantLong := strings.Repeat("l", 1022)
	if err := db.Append(Entry{
		Short: ring.MakeStr512(wantShort + "extra"),
		Long:  ring.MakeStr1024(wantLong + "extra"),
	}); err != nil {
		t.Fatalf("append: %s", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %s", err)
	}

	db, err = ring.Open[Entry](dbPath, ring.Records(16))
	if err != nil {
		t.Fatalf("reopen: %s", err)
	}
	defer db.Close()

	var got []Entry
	for rec, err := range db.Scan() {
		if err != nil {
			t.Fatalf("scan: %s", err)
		}
		got = append(got, rec)
	}
	if len(got) != 1 {
		t.Fatalf("want 1 record; got %d", len(got))
	}
	if !got[0].Short.Equal(wantShort) {
		t.Fatalf("Short mismatch: got len %d", len(got[0].Short.String()))
	}
	if !got[0].Long.Equal(wantLong) {
		t.Fatalf("Long mismatch: got len %d", len(got[0].Long.String()))
	}
}
