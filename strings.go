package ring

type Str16 struct {
	len  uint8
	data [15]byte
}

func MakeStr16(s string) Str16 {
	var out Str16
	n := min(len(s), len(out.data))
	out.len = uint8(n)
	copy(out.data[:n], s[:n])
	return out
}

func (s Str16) String() string {
	return string(s.data[:s.len])
}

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

type Str32 struct {
	len  uint8
	data [31]byte
}

func MakeStr32(s string) Str32 {
	var out Str32
	n := min(len(s), len(out.data))
	out.len = uint8(n)
	copy(out.data[:n], s[:n])
	return out
}

func (s Str32) String() string {
	return string(s.data[:s.len])
}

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

type Str64 struct {
	len  uint8
	data [63]byte
}

func MakeStr64(s string) Str64 {
	var out Str64
	n := min(len(s), len(out.data))
	out.len = uint8(n)
	copy(out.data[:n], s[:n])
	return out
}

func (s Str64) String() string {
	return string(s.data[:s.len])
}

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

type Str128 struct {
	len  uint8
	data [127]byte
}

func MakeStr128(s string) Str128 {
	var out Str128
	n := min(len(s), len(out.data))
	out.len = uint8(n)
	copy(out.data[:n], s[:n])
	return out
}

func (s Str128) String() string {
	return string(s.data[:s.len])
}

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

type Str256 struct {
	len  uint8
	data [255]byte
}

func MakeStr256(s string) Str256 {
	var out Str256
	n := min(len(s), len(out.data))
	out.len = uint8(n)
	copy(out.data[:n], s[:n])
	return out
}

func (s Str256) String() string {
	return string(s.data[:s.len])
}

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

type Str512 struct {
	len  uint16
	data [510]byte
}

func MakeStr512(s string) Str512 {
	var out Str512
	n := min(len(s), len(out.data))
	out.len = uint16(n)
	copy(out.data[:n], s[:n])
	return out
}

func (s Str512) String() string {
	return string(s.data[:s.len])
}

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

type Str1024 struct {
	len  uint16
	data [1022]byte
}

func MakeStr1024(s string) Str1024 {
	var out Str1024
	n := min(len(s), len(out.data))
	out.len = uint16(n)
	copy(out.data[:n], s[:n])
	return out
}

func (s Str1024) String() string {
	return string(s.data[:s.len])
}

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
