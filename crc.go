// Package lunalink implements a LunaLink node (protocol revision 2.0): frame codec,
// MessagePack array encoding, durable outbox, ordered delivery and remote writes.
package lunalink

// CRC16 computes CRC-16/CCITT-FALSE (poly 0x1021, init 0xFFFF) as in spec section 3.3.
func CRC16(data []byte) uint16 {
	crc := uint16(0xFFFF)
	for _, b := range data {
		crc ^= uint16(b) << 8
		for i := 0; i < 8; i++ {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}
