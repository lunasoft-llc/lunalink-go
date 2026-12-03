package lunalink

import (
	"encoding/binary"
	"errors"
	"math"
)

// Encoder is a minimal MessagePack writer. LunaLink only uses arrays, never maps (spec 4.1).
type Encoder struct{ B []byte }

// Nil writes nil.
func (e *Encoder) Nil() { e.B = append(e.B, 0xc0) }

// Bool writes a boolean.
func (e *Encoder) Bool(v bool) {
	if v {
		e.B = append(e.B, 0xc3)
	} else {
		e.B = append(e.B, 0xc2)
	}
}

// Array writes an array header.
func (e *Encoder) Array(n int) {
	switch {
	case n < 16:
		e.B = append(e.B, 0x90|byte(n))
	case n < 1<<16:
		e.B = append(e.B, 0xdc, byte(n>>8), byte(n))
	default:
		e.B = append(e.B, 0xdd, byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	}
}

// Int writes an integer in the smallest representation. Non-negative values use the unsigned
// forms, as the .NET reference encoder does (Appendix A shows 0xcf for 1767225600000).
func (e *Encoder) Int(v int64) {
	switch {
	case v >= 0:
		e.Uint(uint64(v))
	case v >= -32:
		e.B = append(e.B, byte(v))
	case v >= math.MinInt8:
		e.B = append(e.B, 0xd0, byte(v))
	case v >= math.MinInt16:
		e.B = append(e.B, 0xd1, byte(v>>8), byte(v))
	case v >= math.MinInt32:
		e.B = append(e.B, 0xd2, byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
	default:
		e.B = append(e.B, 0xd3)
		e.B = binary.BigEndian.AppendUint64(e.B, uint64(v))
	}
}

// Uint writes an unsigned integer in the smallest representation.
func (e *Encoder) Uint(v uint64) {
	switch {
	case v < 128:
		e.B = append(e.B, byte(v))
	case v <= math.MaxUint8:
		e.B = append(e.B, 0xcc, byte(v))
	case v <= math.MaxUint16:
		e.B = append(e.B, 0xcd, byte(v>>8), byte(v))
	case v <= math.MaxUint32:
		e.B = append(e.B, 0xce, byte(v>>24), byte(v>>16), byte(v>>8), byte(v))
	default:
		e.B = append(e.B, 0xcf)
		e.B = binary.BigEndian.AppendUint64(e.B, v)
	}
}

// Float32 writes a float32.
func (e *Encoder) Float32(v float32) {
	e.B = append(e.B, 0xca)
	e.B = binary.BigEndian.AppendUint32(e.B, math.Float32bits(v))
}

// Float64 writes a float64.
func (e *Encoder) Float64(v float64) {
	e.B = append(e.B, 0xcb)
	e.B = binary.BigEndian.AppendUint64(e.B, math.Float64bits(v))
}

// Str writes a UTF-8 string.
func (e *Encoder) Str(s string) {
	n := len(s)
	switch {
	case n < 32:
		e.B = append(e.B, 0xa0|byte(n))
	case n <= math.MaxUint8:
		e.B = append(e.B, 0xd9, byte(n))
	case n <= math.MaxUint16:
		e.B = append(e.B, 0xda, byte(n>>8), byte(n))
	default:
		e.B = append(e.B, 0xdb, byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	}
	e.B = append(e.B, s...)
}

// Bin writes a byte string.
func (e *Encoder) Bin(b []byte) {
	n := len(b)
	switch {
	case n <= math.MaxUint8:
		e.B = append(e.B, 0xc4, byte(n))
	case n <= math.MaxUint16:
		e.B = append(e.B, 0xc5, byte(n>>8), byte(n))
	default:
		e.B = append(e.B, 0xc6, byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
	}
	e.B = append(e.B, b...)
}

// Raw appends already encoded MessagePack.
func (e *Encoder) Raw(b []byte) { e.B = append(e.B, b...) }

// ErrMsgpack is returned for truncated or unsupported MessagePack input.
var ErrMsgpack = errors.New("lunalink: invalid msgpack")

// Decode decodes one MessagePack value. Result types: nil, bool, int64, uint64 (only above MaxInt64),
// float64, string, []byte, []any. Maps are rejected (spec 4.1).
func Decode(b []byte) (any, error) {
	v, _, err := decode(b, 0)
	return v, err
}

func decode(b []byte, depth int) (any, int, error) {
	if len(b) == 0 || depth > 32 {
		return nil, 0, ErrMsgpack
	}
	c := b[0]
	need := func(n int) bool { return len(b) >= n }
	switch {
	case c < 0x80:
		return int64(c), 1, nil
	case c >= 0xe0:
		return int64(int8(c)), 1, nil
	case c >= 0xa0 && c <= 0xbf:
		return decStr(b, 1, int(c&0x1f))
	case c >= 0x90 && c <= 0x9f:
		return decArr(b, 1, int(c&0x0f), depth)
	}
	switch c {
	case 0xc0:
		return nil, 1, nil
	case 0xc2:
		return false, 1, nil
	case 0xc3:
		return true, 1, nil
	case 0xc4, 0xd9:
		if !need(2) {
			return nil, 0, ErrMsgpack
		}
		if c == 0xc4 {
			return decBin(b, 2, int(b[1]))
		}
		return decStr(b, 2, int(b[1]))
	case 0xc5, 0xda:
		if !need(3) {
			return nil, 0, ErrMsgpack
		}
		l := int(binary.BigEndian.Uint16(b[1:]))
		if c == 0xc5 {
			return decBin(b, 3, l)
		}
		return decStr(b, 3, l)
	case 0xc6, 0xdb:
		if !need(5) {
			return nil, 0, ErrMsgpack
		}
		l := int(binary.BigEndian.Uint32(b[1:]))
		if c == 0xc6 {
			return decBin(b, 5, l)
		}
		return decStr(b, 5, l)
	case 0xca:
		if !need(5) {
			return nil, 0, ErrMsgpack
		}
		return float64(math.Float32frombits(binary.BigEndian.Uint32(b[1:]))), 5, nil
	case 0xcb:
		if !need(9) {
			return nil, 0, ErrMsgpack
		}
		return math.Float64frombits(binary.BigEndian.Uint64(b[1:])), 9, nil
	case 0xcc:
		if !need(2) {
			return nil, 0, ErrMsgpack
		}
		return int64(b[1]), 2, nil
	case 0xcd:
		if !need(3) {
			return nil, 0, ErrMsgpack
		}
		return int64(binary.BigEndian.Uint16(b[1:])), 3, nil
	case 0xce:
		if !need(5) {
			return nil, 0, ErrMsgpack
		}
		return int64(binary.BigEndian.Uint32(b[1:])), 5, nil
	case 0xcf:
		if !need(9) {
			return nil, 0, ErrMsgpack
		}
		u := binary.BigEndian.Uint64(b[1:])
		if u > math.MaxInt64 {
			return u, 9, nil
		}
		return int64(u), 9, nil
	case 0xd0:
		if !need(2) {
			return nil, 0, ErrMsgpack
		}
		return int64(int8(b[1])), 2, nil
	case 0xd1:
		if !need(3) {
			return nil, 0, ErrMsgpack
		}
		return int64(int16(binary.BigEndian.Uint16(b[1:]))), 3, nil
	case 0xd2:
		if !need(5) {
			return nil, 0, ErrMsgpack
		}
		return int64(int32(binary.BigEndian.Uint32(b[1:]))), 5, nil
	case 0xd3:
		if !need(9) {
			return nil, 0, ErrMsgpack
		}
		return int64(binary.BigEndian.Uint64(b[1:])), 9, nil
	case 0xdc:
		if !need(3) {
			return nil, 0, ErrMsgpack
		}
		return decArr(b, 3, int(binary.BigEndian.Uint16(b[1:])), depth)
	case 0xdd:
		if !need(5) {
			return nil, 0, ErrMsgpack
		}
		return decArr(b, 5, int(binary.BigEndian.Uint32(b[1:])), depth)
	}
	return nil, 0, ErrMsgpack
}

func decStr(b []byte, off, n int) (any, int, error) {
	if n < 0 || len(b) < off+n {
		return nil, 0, ErrMsgpack
	}
	return string(b[off : off+n]), off + n, nil
}

func decBin(b []byte, off, n int) (any, int, error) {
	if n < 0 || len(b) < off+n {
		return nil, 0, ErrMsgpack
	}
	return append([]byte{}, b[off:off+n]...), off + n, nil
}

func decArr(b []byte, off, n, depth int) (any, int, error) {
	if n < 0 || n > len(b) {
		return nil, 0, ErrMsgpack
	}
	out := make([]any, 0, n)
	for i := 0; i < n; i++ {
		v, used, err := decode(b[off:], depth+1)
		if err != nil {
			return nil, 0, err
		}
		out = append(out, v)
		off += used
	}
	return out, off, nil
}

// Field helpers: a decoded message is []any. Missing trailing elements yield defaults (spec 4.1).

func fInt(a []any, i int) int64 {
	if i < len(a) {
		switch v := a[i].(type) {
		case int64:
			return v
		case uint64:
			return int64(v)
		case float64:
			return int64(v)
		}
	}
	return 0
}

func fBool(a []any, i int) bool {
	if i < len(a) {
		if v, ok := a[i].(bool); ok {
			return v
		}
	}
	return false
}

func fStr(a []any, i int) string {
	if i < len(a) {
		if v, ok := a[i].(string); ok {
			return v
		}
	}
	return ""
}

func fBin(a []any, i int) []byte {
	if i < len(a) {
		if v, ok := a[i].([]byte); ok {
			return v
		}
	}
	return nil
}

func fStrs(a []any, i int) []string {
	var out []string
	if i < len(a) {
		if arr, ok := a[i].([]any); ok {
			for _, x := range arr {
				if s, ok := x.(string); ok {
					out = append(out, s)
				}
			}
		}
	}
	return out
}
