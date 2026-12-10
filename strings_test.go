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

type fixedStr interface {
	String() string
	Equal(string) bool
}

func testFixedStr[S fixedStr](t *testing.T, maxLen int, makeFn func(string) S) {
	t.Helper()

	var zero S
	if zero.String() != "" || !zero.Equal("") || zero.Equal("a") {
		t.Fatalf("unexpected zero value: %q", zero.String())
	}

	empty := makeFn("")
	if empty.String() != "" || !empty.Equal("") || empty.Equal("a") {
		t.Fatalf("unexpected empty value: %q", empty.String())
	}

	short := "hello"
	s := makeFn(short)
	if s.String() != short {
		t.Fatalf("want %q; got %q", short, s.String())
	}
	if !s.Equal(short) {
		t.Fatalf("expected Equal to return true for %q", short)
	}
	if s.Equal("hella") {
		t.Fatalf("expected Equal to return false for mismatched byte")
	}
	if s.Equal("hell") {
		t.Fatalf("expected Equal to return false for shorter target")
	}
	if s.Equal("hello!") {
		t.Fatalf("expected Equal to return false for longer target")
	}

	exact := strings.Repeat("a", maxLen)
	s = makeFn(exact)
	if s.String() != exact {
		t.Fatalf("want len %d; got %d", len(exact), len(s.String()))
	}
	if !s.Equal(exact) {
		t.Fatalf("expected Equal to return true for exact string")
	}
	if s.Equal("b" + exact[1:]) {
		t.Fatalf("expected Equal to return false for mismatched first byte")
	}
	if s.Equal(exact[:maxLen-1] + "b") {
		t.Fatalf("expected Equal to return false for mismatched last byte")
	}
	if s.Equal(exact + "a") {
		t.Fatalf("expected Equal to return false for longer target")
	}

	over := exact + "xyz"
	trunc := makeFn(over)
	if trunc.String() != exact || !trunc.Equal(exact) || trunc.Equal(over) {
		t.Fatalf("expected truncation to %d bytes; got len %d", maxLen, len(trunc.String()))
	}
}

func TestStr16(t *testing.T)   { testFixedStr(t, 15, ring.MakeStr16) }
func TestStr32(t *testing.T)   { testFixedStr(t, 31, ring.MakeStr32) }
func TestStr64(t *testing.T)   { testFixedStr(t, 63, ring.MakeStr64) }
func TestStr128(t *testing.T)  { testFixedStr(t, 127, ring.MakeStr128) }
func TestStr256(t *testing.T)  { testFixedStr(t, 255, ring.MakeStr256) }
func TestStr512(t *testing.T)  { testFixedStr(t, 510, ring.MakeStr512) }
func TestStr1024(t *testing.T) { testFixedStr(t, 1022, ring.MakeStr1024) }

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
