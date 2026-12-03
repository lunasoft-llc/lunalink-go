package lunalink

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
)

// GUID is a tag identifier held in text order (RFC 4122 byte order).
// On the wire it uses .NET Guid.ToByteArray() order (spec 5.2): see Wire and GUIDFromWire.
type GUID [16]byte

// ParseGUID parses 00112233-4455-6677-8899-aabbccddeeff.
func ParseGUID(s string) (GUID, error) {
	var g GUID
	h := strings.ReplaceAll(strings.Trim(s, "{}"), "-", "")
	b, err := hex.DecodeString(h)
	if err != nil || len(b) != 16 {
		return g, fmt.Errorf("lunalink: invalid guid %q", s)
	}
	copy(g[:], b)
	return g, nil
}

// String returns the text form.
func (g GUID) String() string {
	h := hex.EncodeToString(g[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

// Wire returns the 16 bytes in .NET order: groups 1 to 3 byte-swapped.
func (g GUID) Wire() []byte {
	w := make([]byte, 16)
	copy(w, g[:])
	w[0], w[1], w[2], w[3] = g[3], g[2], g[1], g[0]
	w[4], w[5] = g[5], g[4]
	w[6], w[7] = g[7], g[6]
	return w
}

// GUIDFromWire converts .NET order bytes to a GUID.
func GUIDFromWire(w []byte) (GUID, bool) {
	var g GUID
	if len(w) != 16 {
		return g, false
	}
	g = GUID{w[3], w[2], w[1], w[0], w[5], w[4], w[7], w[6]}
	copy(g[8:], w[8:])
	return g, true
}

// DataType values (spec 5.3). Types 10 to 13 need arrays-v1 and are not implemented by this node.
const (
	TypeBool    = 0
	TypeInt16   = 1
	TypeUInt16  = 2
	TypeInt32   = 3
	TypeUInt32  = 4
	TypeFloat32 = 5
	TypeFloat64 = 6
	TypeString  = 7
	TypeEnum    = 8
	TypeJSON    = 9
)

// Quality values (spec 5.4).
const (
	QualityGood         = 1
	QualityBad          = 2
	QualityUncertain    = 3
	QualityNotConnected = 4
)

func toInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int8:
		return int64(x), true
	case int16:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case uint8:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint32:
		return int64(x), true
	case uint64:
		return int64(x), true
	case float32:
		return int64(x), true
	case float64:
		return int64(x), true
	}
	return 0, false
}

func toFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case float32:
		return float64(x), true
	case float64:
		return x, true
	}
	if i, ok := toInt64(v); ok {
		return float64(i), true
	}
	return 0, false
}

// EncodeValue encodes v as ValueBytes for dataType (spec 5.3). A nil value gives empty bytes (null).
func EncodeValue(dataType int, v any) ([]byte, error) {
	if v == nil {
		return []byte{}, nil
	}
	bad := fmt.Errorf("lunalink: cannot encode %T as data type %d", v, dataType)
	switch dataType {
	case TypeBool:
		b, ok := v.(bool)
		if !ok {
			return nil, bad
		}
		if b {
			return []byte{1}, nil
		}
		return []byte{0}, nil
	case TypeInt16, TypeUInt16:
		i, ok := toInt64(v)
		if !ok {
			return nil, bad
		}
		return binary.BigEndian.AppendUint16(nil, uint16(i)), nil
	case TypeInt32, TypeUInt32:
		i, ok := toInt64(v)
		if !ok {
			return nil, bad
		}
		return binary.BigEndian.AppendUint32(nil, uint32(i)), nil
	case TypeFloat32:
		f, ok := toFloat64(v)
		if !ok {
			return nil, bad
		}
		return binary.BigEndian.AppendUint32(nil, math.Float32bits(float32(f))), nil
	case TypeFloat64:
		f, ok := toFloat64(v)
		if !ok {
			return nil, bad
		}
		return binary.BigEndian.AppendUint64(nil, math.Float64bits(f)), nil
	case TypeString, TypeEnum, TypeJSON:
		s, ok := v.(string)
		if !ok {
			return nil, bad
		}
		return []byte(s), nil
	}
	return nil, fmt.Errorf("lunalink: unsupported data type %d", dataType)
}

// DecodeValue decodes ValueBytes: bool, int64, uint64 (UInt32/UInt16 give int64), float64 or string.
// Empty bytes decode to nil. Unknown types decode as UTF-8 text (spec 5.3).
func DecodeValue(dataType int, b []byte) any {
	if len(b) == 0 {
		return nil
	}
	switch dataType {
	case TypeBool:
		return b[0] != 0
	case TypeInt16:
		if len(b) >= 2 {
			return int64(int16(binary.BigEndian.Uint16(b)))
		}
	case TypeUInt16:
		if len(b) >= 2 {
			return int64(binary.BigEndian.Uint16(b))
		}
	case TypeInt32:
		if len(b) >= 4 {
			return int64(int32(binary.BigEndian.Uint32(b)))
		}
	case TypeUInt32:
		if len(b) >= 4 {
			return int64(binary.BigEndian.Uint32(b))
		}
	case TypeFloat32:
		if len(b) >= 4 {
			return float64(math.Float32frombits(binary.BigEndian.Uint32(b)))
		}
	case TypeFloat64:
		if len(b) >= 8 {
			return math.Float64frombits(binary.BigEndian.Uint64(b))
		}
	}
	return string(b)
}
