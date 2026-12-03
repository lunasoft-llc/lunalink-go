package lunalink

// Message encoders and decoders (spec section 7). Every message is a MessagePack array.

// Item is one tag value (TagDeltaItem, spec 5.5).
type Item struct {
	TagID       GUID
	Name        string // optional
	Value       any    // see EncodeValue
	DataType    int
	Quality     int
	TimestampMs int64
}

// Hello is spec 7.1.
type Hello struct {
	NodeID       string
	NodeName     string
	Version      string
	Capabilities []string
	TimestampMs  int64
	AuthToken    string // empty means nil
}

// HelloAck is spec 7.2.
type HelloAck struct {
	AssignedNodeID    string
	ServerTimeMs      int64
	HeartbeatInterval int64
	Accepted          bool
	RejectReason      string
	Capabilities      []string
	SupportedVersions []int64
}

// TagDeltaAck is spec 7.4.
type TagDeltaAck struct {
	NodeSequence     int64
	Accepted         bool
	ExpectedSequence int64
	Duplicate        bool
	Error            string
}

// WriteCmd is spec 7.5.
type WriteCmd struct {
	SeqRef      uint32
	TagID       GUID
	ValueBytes  []byte
	DataType    int
	TagName     string
	CommandID   string
	HasCommand  bool
	ExpiresAtMs int64
	QueryOnly   bool
}

// Write status values (spec 7.6).
const (
	StatusUnknown   = 0
	StatusSucceeded = 1
	StatusFailed    = 2
	StatusExpired   = 3
)

// EncodeItem encodes one TagDeltaItem.
func EncodeItem(it Item) ([]byte, error) {
	vb, err := EncodeValue(it.DataType, it.Value)
	if err != nil {
		return nil, err
	}
	e := &Encoder{}
	e.Array(6)
	e.Bin(it.TagID.Wire())
	e.Bin(vb)
	e.Uint(uint64(it.Quality))
	e.Int(it.TimestampMs)
	e.Uint(uint64(it.DataType))
	if it.Name == "" {
		e.Nil()
	} else {
		e.Str(it.Name)
	}
	return e.B, nil
}

func strOrNil(e *Encoder, s string) {
	if s == "" {
		e.Nil()
	} else {
		e.Str(s)
	}
}

// EncodeHello encodes a Hello payload.
func EncodeHello(h Hello) []byte {
	e := &Encoder{}
	e.Array(6)
	e.Str(h.NodeID)
	e.Str(h.NodeName)
	e.Str(h.Version)
	e.Array(len(h.Capabilities))
	for _, c := range h.Capabilities {
		e.Str(c)
	}
	e.Int(h.TimestampMs)
	strOrNil(e, h.AuthToken)
	return e.B
}

// EncodeTagDelta builds a TagDelta payload from already encoded items.
func EncodeTagDelta(items [][]byte, batchTsMs, nodeSeq int64, resync bool) []byte {
	e := &Encoder{}
	e.Array(4)
	e.Array(len(items))
	for _, it := range items {
		e.Raw(it)
	}
	e.Int(batchTsMs)
	e.Int(nodeSeq)
	e.Bool(resync)
	return e.B
}

// EncodeAck encodes an Ack payload.
func EncodeAck(ackedSeq uint32) []byte {
	e := &Encoder{}
	e.Array(1)
	e.Uint(uint64(ackedSeq))
	return e.B
}

// EncodeTagWriteAck encodes a TagWriteAck payload.
func EncodeTagWriteAck(seqRef uint32, status int, commandID string, hasCommand bool) []byte {
	e := &Encoder{}
	e.Array(5)
	e.Uint(uint64(seqRef))
	e.Bool(status == StatusSucceeded)
	if status == StatusSucceeded {
		e.Nil()
	} else {
		e.Str(StatusName(status))
	}
	if hasCommand {
		e.Str(commandID)
	} else {
		e.Nil()
	}
	e.Int(int64(status))
	return e.B
}

// StatusName names a write status.
func StatusName(s int) string {
	switch s {
	case StatusSucceeded:
		return "Succeeded"
	case StatusFailed:
		return "Failed"
	case StatusExpired:
		return "Expired"
	}
	return "Unknown"
}

// EncodeHeartbeat encodes a Heartbeat with keys 0 to 10 (the rest take defaults).
func EncodeHeartbeat(tsMs, pendingBatches, pendingValues, pendingBytes int64, oldestAgeSec float64, connectedAtMs, reconnects int64) []byte {
	e := &Encoder{}
	e.Array(11)
	e.Int(tsMs)
	e.Int(0)
	e.Float32(0)
	e.Int(0)
	e.Int(pendingBatches)
	e.Int(pendingValues)
	e.Int(pendingBytes)
	e.Float64(oldestAgeSec)
	e.Nil()
	e.Int(connectedAtMs)
	e.Int(reconnects)
	return e.B
}

// EncodeGoodbye encodes a Goodbye payload.
func EncodeGoodbye(reason string) []byte {
	e := &Encoder{}
	e.Array(1)
	strOrNil(e, reason)
	return e.B
}

// DecodeHelloAck decodes a HelloAck payload.
func DecodeHelloAck(p []byte) (HelloAck, error) {
	v, err := Decode(p)
	a, ok := v.([]any)
	if err != nil || !ok {
		return HelloAck{}, ErrMsgpack
	}
	h := HelloAck{
		AssignedNodeID:    fStr(a, 0),
		ServerTimeMs:      fInt(a, 1),
		HeartbeatInterval: 5,
		Accepted:          fBool(a, 3),
		RejectReason:      fStr(a, 4),
		Capabilities:      fStrs(a, 5),
	}
	if len(a) > 2 {
		h.HeartbeatInterval = fInt(a, 2)
	}
	if len(a) > 6 {
		if arr, ok := a[6].([]any); ok {
			for i := range arr {
				h.SupportedVersions = append(h.SupportedVersions, fInt(arr, i))
			}
		}
	}
	return h, nil
}

// DecodeTagDeltaAck decodes a TagDeltaAck payload.
func DecodeTagDeltaAck(p []byte) (TagDeltaAck, error) {
	v, err := Decode(p)
	a, ok := v.([]any)
	if err != nil || !ok {
		return TagDeltaAck{}, ErrMsgpack
	}
	return TagDeltaAck{
		NodeSequence:     fInt(a, 0),
		Accepted:         fBool(a, 1),
		ExpectedSequence: fInt(a, 2),
		Duplicate:        fBool(a, 3),
		Error:            fStr(a, 4),
	}, nil
}

// DecodeWriteCmd decodes a TagWriteCmd payload.
func DecodeWriteCmd(p []byte) (WriteCmd, error) {
	v, err := Decode(p)
	a, ok := v.([]any)
	if err != nil || !ok {
		return WriteCmd{}, ErrMsgpack
	}
	c := WriteCmd{
		SeqRef:      uint32(fInt(a, 0)),
		ValueBytes:  fBin(a, 2),
		DataType:    int(fInt(a, 3)),
		TagName:     fStr(a, 4),
		ExpiresAtMs: fInt(a, 6),
		QueryOnly:   fBool(a, 7),
	}
	if g, ok := GUIDFromWire(fBin(a, 1)); ok {
		c.TagID = g
	}
	if len(a) > 5 {
		if s, ok := a[5].(string); ok {
			c.CommandID, c.HasCommand = s, true
		}
	}
	return c, nil
}

// DecodeError decodes an Error payload.
func DecodeError(p []byte) (code int64, msg string) {
	v, _ := Decode(p)
	if a, ok := v.([]any); ok {
		return fInt(a, 0), fStr(a, 1)
	}
	return 0, ""
}
