package lunalink

import (
	"bytes"
	"encoding/hex"
	"strings"
	"testing"
)

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

const ts = 1767225600000

func TestA1CRC16(t *testing.T) {
	if got := CRC16([]byte("123456789")); got != 0x29B1 {
		t.Fatalf("crc = %#x", got)
	}
}

func TestA2Guid(t *testing.T) {
	g, err := ParseGUID("00112233-4455-6677-8899-aabbccddeeff")
	if err != nil {
		t.Fatal(err)
	}
	want := unhex(t, "33221100554477668899aabbccddeeff")
	if !bytes.Equal(g.Wire(), want) {
		t.Fatalf("wire = %x", g.Wire())
	}
	back, ok := GUIDFromWire(want)
	if !ok || back != g || back.String() != "00112233-4455-6677-8899-aabbccddeeff" {
		t.Fatalf("round trip %v", back)
	}
}

func TestA3Float32(t *testing.T) {
	b, err := EncodeValue(TypeFloat32, 21.5)
	if err != nil || !bytes.Equal(b, unhex(t, "41ac0000")) {
		t.Fatalf("%x %v", b, err)
	}
}

func TestA4PingFrame(t *testing.T) {
	e := &Encoder{}
	e.Array(1)
	e.Int(ts)
	want := unhex(t, "4c4c4e4b 01 0c 00 00000001 0000000a 91cf0000019b76daa800 84d2")
	got := EncodeFrame(Frame{Type: MsgPing, Seq: 1, Payload: e.B}, true)
	if !bytes.Equal(got, want) {
		t.Fatalf("got  %x\nwant %x", got, want)
	}
	f, err := ReadFrame(bytes.NewReader(want), MaxPayloadSize, true)
	if err != nil || f.Type != MsgPing || f.Seq != 1 {
		t.Fatalf("read: %+v %v", f, err)
	}
	// Corrupt one byte: CRC error, stream stays aligned.
	bad := append([]byte{}, want...)
	bad[16] ^= 0xff
	r := bytes.NewReader(append(bad, want...))
	if _, err := ReadFrame(r, MaxPayloadSize, true); err != ErrBadCRC {
		t.Fatalf("want crc error, got %v", err)
	}
	if _, err := ReadFrame(r, MaxPayloadSize, true); err != nil {
		t.Fatalf("second frame: %v", err)
	}
	// no-crc: field is not validated.
	if _, err := ReadFrame(bytes.NewReader(bad), MaxPayloadSize, false); err != nil {
		t.Fatal(err)
	}
}

func TestA5Hello(t *testing.T) {
	want := unhex(t, "96 a6 6e6f64652d31 a6 4c696e652031 a5 312e302e30 91 a9 7461672d64656c7461 cf0000019b76daa800 a6 736563726574")
	got := EncodeHello(Hello{NodeID: "node-1", NodeName: "Line 1", Version: "1.0.0",
		Capabilities: []string{"tag-delta"}, TimestampMs: ts, AuthToken: "secret"})
	if !bytes.Equal(got, want) {
		t.Fatalf("got  %x\nwant %x", got, want)
	}
}

func TestA6TagDelta(t *testing.T) {
	id, _ := ParseGUID("00112233-4455-6677-8899-aabbccddeeff")
	item, err := EncodeItem(Item{TagID: id, Name: "T1", Value: float32(21.5), DataType: TypeFloat32, Quality: QualityGood, TimestampMs: ts})
	if err != nil {
		t.Fatal(err)
	}
	got := EncodeTagDelta([][]byte{item}, ts, 42, false)
	want := unhex(t, "94 91 96 c410 33221100554477668899aabbccddeeff c404 41ac0000 01 cf0000019b76daa800 05 a2 5431 cf0000019b76daa800 2a c2")
	if !bytes.Equal(got, want) {
		t.Fatalf("got  %x\nwant %x", got, want)
	}
}

func TestA7Acks(t *testing.T) {
	if got := EncodeAck(7); !bytes.Equal(got, unhex(t, "9107")) {
		t.Fatalf("ack %x", got)
	}
	got := EncodeTagWriteAck(1, StatusSucceeded, "c1", true)
	if !bytes.Equal(got, unhex(t, "95 01 c3 c0 a263 31 01")) {
		t.Fatalf("writeack %x", got)
	}
}

func TestMsgpackIntegerForms(t *testing.T) {
	// Decoders must accept any valid integer encoding (spec 4.1).
	for _, c := range []struct {
		hex  string
		want int64
	}{
		{"07", 7}, {"cc07", 7}, {"cd0007", 7}, {"ce00000007", 7}, {"cf0000000000000007", 7},
		{"d007", 7}, {"d10007", 7}, {"d200000007", 7}, {"d30000000000000007", 7},
		{"ff", -1}, {"d0ff", -1}, {"d1ffff", -1}, {"d3ffffffffffffffff", -1},
	} {
		v, err := Decode(unhex(t, c.hex))
		if err != nil || v.(int64) != c.want {
			t.Errorf("%s: %v %v", c.hex, v, err)
		}
	}
}

func TestIntEncodeSmallest(t *testing.T) {
	for _, c := range []struct {
		v   int64
		hex string
	}{{0, "00"}, {127, "7f"}, {128, "cc80"}, {256, "cd0100"}, {70000, "ce00011170"}, {-1, "ff"}, {-33, "d0df"}, {-129, "d1ff7f"}} {
		e := &Encoder{}
		e.Int(c.v)
		if hex.EncodeToString(e.B) != c.hex {
			t.Errorf("%d: %x want %s", c.v, e.B, c.hex)
		}
	}
}

func TestValueRoundTrip(t *testing.T) {
	cases := []struct {
		dt   int
		in   any
		want any
	}{
		{TypeBool, true, true}, {TypeBool, false, false},
		{TypeInt16, -5, int64(-5)}, {TypeUInt16, 65535, int64(65535)},
		{TypeInt32, -100000, int64(-100000)}, {TypeUInt32, uint32(4000000000), int64(4000000000)},
		{TypeFloat32, 21.5, 21.5}, {TypeFloat64, 3.14159, 3.14159},
		{TypeString, "hi", "hi"}, {TypeEnum, "RUN", "RUN"}, {TypeJSON, `{"a":1}`, `{"a":1}`},
	}
	for _, c := range cases {
		b, err := EncodeValue(c.dt, c.in)
		if err != nil {
			t.Fatal(err)
		}
		if got := DecodeValue(c.dt, b); got != c.want {
			t.Errorf("type %d: got %v want %v", c.dt, got, c.want)
		}
	}
	if b, _ := EncodeValue(TypeInt32, nil); len(b) != 0 || DecodeValue(TypeInt32, b) != nil {
		t.Error("null value must be empty bytes")
	}
	// Big-endian layout checks.
	b, _ := EncodeValue(TypeInt16, -2)
	if !bytes.Equal(b, []byte{0xff, 0xfe}) {
		t.Errorf("int16 %x", b)
	}
	b, _ = EncodeValue(TypeFloat64, 1.0)
	if !bytes.Equal(b, unhex(t, "3ff0000000000000")) {
		t.Errorf("float64 %x", b)
	}
}

func TestDecodeHelloAckAndDefaults(t *testing.T) {
	e := &Encoder{}
	e.Array(6)
	e.Str("n")
	e.Int(5)
	e.Int(2)
	e.Bool(true)
	e.Nil()
	e.Array(3)
	e.Str("caps-v1")
	e.Str("goodbye")
	e.Str("window=8")
	a, err := DecodeHelloAck(e.B)
	if err != nil || !a.Accepted || a.HeartbeatInterval != 2 || len(a.Capabilities) != 3 || a.SupportedVersions != nil {
		t.Fatalf("%+v %v", a, err)
	}
	// Missing trailing elements take defaults; extra elements are ignored.
	a, _ = DecodeHelloAck(unhex(t, "91a16e"))
	if a.Accepted || a.HeartbeatInterval != 5 {
		t.Fatalf("defaults: %+v", a)
	}
	ack, _ := DecodeTagDeltaAck(unhex(t, "94 2a c3 2b c2 c0 01 02"))
	if ack.NodeSequence != 42 || !ack.Accepted || ack.ExpectedSequence != 43 || ack.Duplicate {
		t.Fatalf("%+v", ack)
	}
}
