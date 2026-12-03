package lunalink

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// Frame constants (spec section 3).
const (
	Magic          = 0x4C4C4E4B
	FrameVersion   = 1
	HeaderSize     = 15
	MaxPayloadSize = 4 * 1024 * 1024

	FlagCompressed  = 0x01
	FlagRequiresAck = 0x02
)

// Message types (spec section 7).
const (
	MsgHello           = 0x01
	MsgHelloAck        = 0x02
	MsgTagDelta        = 0x03
	MsgTagWriteCmd     = 0x04
	MsgTagWriteAck     = 0x05
	MsgHeartbeat       = 0x06
	MsgHeartbeatAck    = 0x07
	MsgSnapshotReq     = 0x08
	MsgSnapshotResp    = 0x09
	MsgSubscribe       = 0x0A
	MsgError           = 0x0B
	MsgPing            = 0x0C
	MsgPong            = 0x0D
	MsgAck             = 0x0E
	MsgTagDeltaAck     = 0x0F
	MsgHistoryBatch    = 0x10
	MsgHistoryBatchAck = 0x11
	MsgGoodbye         = 0x12
	MsgBrowseReq       = 0x13
	MsgBrowseResp      = 0x14
	MsgEventAck        = 0x15
)

// ErrBadMagic is returned when a frame does not start with the magic. The stream cannot be resynchronised.
var ErrBadMagic = errors.New("lunalink: bad magic")

// ErrFrameTooLarge is returned when PayloadLen exceeds the receiver's limit.
var ErrFrameTooLarge = errors.New("lunalink: frame too large")

// ErrBadCRC is returned for a frame whose CRC does not match. The frame was fully consumed.
var ErrBadCRC = errors.New("lunalink: crc mismatch")

// Frame is one decoded frame.
type Frame struct {
	Version byte
	Type    byte
	Flags   byte
	Seq     uint32
	Payload []byte
}

// EncodeFrame serialises a frame. When computeCRC is false the CRC field is 0x0000 (no-crc).
func EncodeFrame(f Frame, computeCRC bool) []byte {
	v := f.Version
	if v == 0 {
		v = FrameVersion
	}
	buf := make([]byte, HeaderSize+len(f.Payload)+2)
	binary.BigEndian.PutUint32(buf[0:], Magic)
	buf[4] = v
	buf[5] = f.Type
	buf[6] = f.Flags
	binary.BigEndian.PutUint32(buf[7:], f.Seq)
	binary.BigEndian.PutUint32(buf[11:], uint32(len(f.Payload)))
	copy(buf[HeaderSize:], f.Payload)
	if computeCRC {
		binary.BigEndian.PutUint16(buf[HeaderSize+len(f.Payload):], CRC16(buf[:HeaderSize+len(f.Payload)]))
	}
	return buf
}

// ReadFrame reads one frame. maxPayload bounds PayloadLen. With checkCRC false the CRC is not validated.
// On ErrBadCRC the returned frame is still filled in and the stream stays aligned.
func ReadFrame(r io.Reader, maxPayload int, checkCRC bool) (Frame, error) {
	var h [HeaderSize]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return Frame{}, err
	}
	if binary.BigEndian.Uint32(h[0:]) != Magic {
		return Frame{}, ErrBadMagic
	}
	n := binary.BigEndian.Uint32(h[11:])
	if maxPayload <= 0 || maxPayload > MaxPayloadSize {
		maxPayload = MaxPayloadSize
	}
	if int64(n) > int64(maxPayload) {
		return Frame{}, fmt.Errorf("%w: %d", ErrFrameTooLarge, n)
	}
	body := make([]byte, int(n)+2)
	if _, err := io.ReadFull(r, body); err != nil {
		return Frame{}, err
	}
	f := Frame{Version: h[4], Type: h[5], Flags: h[6], Seq: binary.BigEndian.Uint32(h[7:]), Payload: body[:n:n]}
	if checkCRC {
		crc := CRC16(append(append([]byte{}, h[:]...), f.Payload...))
		if crc != binary.BigEndian.Uint16(body[n:]) {
			return f, ErrBadCRC
		}
	}
	return f, nil
}
