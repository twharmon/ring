package ring

import (
	"fmt"
	"hash/crc32"
	"reflect"
	"strconv"
	"time"
	"unsafe"
)

func validate[T any]() (int64, uint32, error) {
	t := reflect.TypeFor[T]()
	if t.Kind() != reflect.Struct {
		return 0, 0, fmt.Errorf("must be struct")
	}
	hash := crc32.NewIEEE()
	for sf := range t.Fields() {
		if !sf.IsExported() {
			return 0, 0, fmt.Errorf("unexported field %s", sf.Name)
		}
		if sf.Anonymous {
			return 0, 0, fmt.Errorf("anonymous field %s", sf.Name)
		}
		hash.Write([]byte(sf.Name))
		hash.Write([]byte(strconv.Itoa(int(sf.Offset))))
		switch sf.Type.Kind() {
		case reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64:
			hash.Write([]byte(sf.Type.Kind().String()))
		default:
			switch sf.Type {
			case reflect.TypeFor[time.Duration](), reflect.TypeFor[Str32](), reflect.TypeFor[Str64](), reflect.TypeFor[Str128](), reflect.TypeFor[Str256](), reflect.TypeFor[Str512](), reflect.TypeFor[Str1024]():
				hash.Write([]byte(sf.Type.String()))
			default:
				return 0, 0, fmt.Errorf("invalid type %s", sf.Type.String())
			}
		}
		hash.Write([]byte(":"))
	}
	return int64(unsafe.Sizeof(record[T]{})), hash.Sum32(), nil
}
