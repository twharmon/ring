package ring

// Str16 is a fixed-size 16-byte string holding up to 15 bytes of data.
type Str16 struct {
	len  uint8
	data [15]byte
}

// MakeStr16 returns a Str16 containing s, truncating to 15 bytes if longer.
func MakeStr16(s string) Str16 {
	var out Str16
	n := min(len(s), len(out.data))
	out.len = uint8(n)
	copy(out.data[:n], s[:n])
	return out
}

// String returns the string value stored in s.
func (s Str16) String() string {
	return string(s.data[:s.len])
}

// Equal reports whether the value stored in s equals target.
func (s Str16) Equal(target string) bool {
	if int(s.len) != len(target) {
		return false
	}
	for i := range int(s.len) {
		if s.data[i] != target[i] {
			return false
		}
	}
	return true
}

// Str32 is a fixed-size 32-byte string holding up to 31 bytes of data.
type Str32 struct {
	len  uint8
	data [31]byte
}

// MakeStr32 returns a Str32 containing s, truncating to 31 bytes if longer.
func MakeStr32(s string) Str32 {
	var out Str32
	n := min(len(s), len(out.data))
	out.len = uint8(n)
	copy(out.data[:n], s[:n])
	return out
}

// String returns the string value stored in s.
func (s Str32) String() string {
	return string(s.data[:s.len])
}

// Equal reports whether the value stored in s equals target.
func (s Str32) Equal(target string) bool {
	if int(s.len) != len(target) {
		return false
	}
	for i := range int(s.len) {
		if s.data[i] != target[i] {
			return false
		}
	}
	return true
}

// Str64 is a fixed-size 64-byte string holding up to 63 bytes of data.
type Str64 struct {
	len  uint8
	data [63]byte
}

// MakeStr64 returns a Str64 containing s, truncating to 63 bytes if longer.
func MakeStr64(s string) Str64 {
	var out Str64
	n := min(len(s), len(out.data))
	out.len = uint8(n)
	copy(out.data[:n], s[:n])
	return out
}

// String returns the string value stored in s.
func (s Str64) String() string {
	return string(s.data[:s.len])
}

// Equal reports whether the value stored in s equals target.
func (s Str64) Equal(target string) bool {
	if int(s.len) != len(target) {
		return false
	}
	for i := range int(s.len) {
		if s.data[i] != target[i] {
			return false
		}
	}
	return true
}

// Str128 is a fixed-size 128-byte string holding up to 127 bytes of data.
type Str128 struct {
	len  uint8
	data [127]byte
}

// MakeStr128 returns a Str128 containing s, truncating to 127 bytes if longer.
func MakeStr128(s string) Str128 {
	var out Str128
	n := min(len(s), len(out.data))
	out.len = uint8(n)
	copy(out.data[:n], s[:n])
	return out
}

// String returns the string value stored in s.
func (s Str128) String() string {
	return string(s.data[:s.len])
}

// Equal reports whether the value stored in s equals target.
func (s Str128) Equal(target string) bool {
	if int(s.len) != len(target) {
		return false
	}
	for i := range int(s.len) {
		if s.data[i] != target[i] {
			return false
		}
	}
	return true
}

// Str256 is a fixed-size 256-byte string holding up to 255 bytes of data.
type Str256 struct {
	len  uint8
	data [255]byte
}

// MakeStr256 returns a Str256 containing s, truncating to 255 bytes if longer.
func MakeStr256(s string) Str256 {
	var out Str256
	n := min(len(s), len(out.data))
	out.len = uint8(n)
	copy(out.data[:n], s[:n])
	return out
}

// String returns the string value stored in s.
func (s Str256) String() string {
	return string(s.data[:s.len])
}

// Equal reports whether the value stored in s equals target.
func (s Str256) Equal(target string) bool {
	if int(s.len) != len(target) {
		return false
	}
	for i := range int(s.len) {
		if s.data[i] != target[i] {
			return false
		}
	}
	return true
}

// Str512 is a fixed-size 512-byte string holding up to 510 bytes of data.
type Str512 struct {
	len  uint16
	data [510]byte
}

// MakeStr512 returns a Str512 containing s, truncating to 510 bytes if longer.
func MakeStr512(s string) Str512 {
	var out Str512
	n := min(len(s), len(out.data))
	out.len = uint16(n)
	copy(out.data[:n], s[:n])
	return out
}

// String returns the string value stored in s.
func (s Str512) String() string {
	return string(s.data[:s.len])
}

// Equal reports whether the value stored in s equals target.
func (s Str512) Equal(target string) bool {
	if int(s.len) != len(target) {
		return false
	}
	for i := range int(s.len) {
		if s.data[i] != target[i] {
			return false
		}
	}
	return true
}

// Str1024 is a fixed-size 1024-byte string holding up to 1022 bytes of data.
type Str1024 struct {
	len  uint16
	data [1022]byte
}

// MakeStr1024 returns a Str1024 containing s, truncating to 1022 bytes if longer.
func MakeStr1024(s string) Str1024 {
	var out Str1024
	n := min(len(s), len(out.data))
	out.len = uint16(n)
	copy(out.data[:n], s[:n])
	return out
}

// String returns the string value stored in s.
func (s Str1024) String() string {
	return string(s.data[:s.len])
}

// Equal reports whether the value stored in s equals target.
func (s Str1024) Equal(target string) bool {
	if int(s.len) != len(target) {
		return false
	}
	for i := range int(s.len) {
		if s.data[i] != target[i] {
			return false
		}
	}
	return true
}
