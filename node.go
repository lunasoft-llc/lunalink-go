package lunalink

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// WriteHandler executes a remote write. Return nil for success, an error for failure.
// Return ErrWriteUnknown when the outcome cannot be determined (status stays Unknown, spec 9.2).
type WriteHandler func(tag GUID, name string, dataType int, value any) error

// ErrWriteUnknown marks a write whose outcome is unknown.
var ErrWriteUnknown = errors.New("lunalink: write outcome unknown")

// Config configures a Node.
type Config struct {
	Addr      string // master host:port
	NodeID    string // stable identity, required
	NodeName  string
	Version   string
	AuthToken string
	StorePath string      // bbolt file, required
	TLS       *tls.Config // nil for plain TCP; MinVersion is forced to TLS 1.3

	Window         int           // delivery window offered, 1 (default) to 256
	MaxPayload     int           // max-payload offered, default 65536 (min 512)
	AckTimeout     time.Duration // default 5 s
	ReconnectDelay time.Duration // default 5 s
	CollapseAt     int           // resync when the backlog reaches this many batches, default 1024 (0 keeps default, <0 disables)
	OnWrite        WriteHandler  // nil: every write fails
	Logf           func(format string, args ...any)
}

// Node is a LunaLink node. Publish values with Publish, run the connection loop with Run.
type Node struct {
	cfg   Config
	store *Store

	wake chan struct{}

	mu        sync.Mutex
	conn      net.Conn
	reconnect int64
	cmdMu     sync.Mutex
}

// NewNode opens the durable store and returns a node.
func NewNode(cfg Config) (*Node, error) {
	if cfg.NodeID == "" || strings.TrimSpace(cfg.NodeID) == "" {
		return nil, errors.New("lunalink: NodeID required")
	}
	if cfg.StorePath == "" {
		return nil, errors.New("lunalink: StorePath required")
	}
	if cfg.Window < 1 {
		cfg.Window = 1
	}
	if cfg.Window > 256 {
		cfg.Window = 256
	}
	if cfg.MaxPayload == 0 {
		cfg.MaxPayload = 65536
	}
	if cfg.MaxPayload < 512 {
		cfg.MaxPayload = 512
	}
	if cfg.AckTimeout <= 0 {
		cfg.AckTimeout = 5 * time.Second
	}
	if cfg.ReconnectDelay <= 0 {
		cfg.ReconnectDelay = 5 * time.Second
	}
	if cfg.CollapseAt == 0 {
		cfg.CollapseAt = 1024
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	st, err := OpenStore(cfg.StorePath)
	if err != nil {
		return nil, err
	}
	return &Node{cfg: cfg, store: st, wake: make(chan struct{}, 1)}, nil
}

// Store gives access to the durable state (for diagnostics and tests).
func (n *Node) Store() *Store { return n.store }

// Close releases the store. Call after Run returned.
func (n *Node) Close() error { return n.store.Close() }

// Publish persists a batch in the outbox. It returns once the batch is durable.
// Large input is split into batches of at most 500 values.
func (n *Node) Publish(items []Item) error {
	const maxBatch = 500
	for len(items) > 0 {
		k := len(items)
		if k > maxBatch {
			k = maxBatch
		}
		enc := make([][]byte, 0, k)
		ids := make([]GUID, 0, k)
		now := time.Now().UnixMilli()
		for _, it := range items[:k] {
			if it.Quality == 0 {
				it.Quality = QualityGood
			}
			if it.TimestampMs == 0 {
				it.TimestampMs = now
			}
			b, err := EncodeItem(it)
			if err != nil {
				return err
			}
			enc = append(enc, b)
			ids = append(ids, it.TagID)
		}
		if _, err := n.store.Enqueue(enc, ids, now); err != nil {
			return err
		}
		items = items[k:]
	}
	select {
	case n.wake <- struct{}{}:
	default:
	}
	return nil
}

// DropConnection closes the current TCP connection without Goodbye (used to test recovery).
func (n *Node) DropConnection() {
	n.mu.Lock()
	if n.conn != nil {
		n.conn.Close()
	}
	n.mu.Unlock()
}

// Run connects and serves until ctx is cancelled, reconnecting after failures.
// On cancellation it sends Goodbye (when negotiated) and returns.
func (n *Node) Run(ctx context.Context) error {
	for {
		err := n.session(ctx)
		if ctx.Err() != nil {
			return nil
		}
		n.cfg.Logf("session ended: %v", err)
		n.mu.Lock()
		n.reconnect++
		n.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(n.cfg.ReconnectDelay):
		}
	}
}

type session struct {
	n       *Node
	conn    net.Conn
	wmu     sync.Mutex
	txSeq   uint32
	goodbye bool
}

func (s *session) send(typ byte, payload []byte) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	s.txSeq++
	s.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	_, err := s.conn.Write(EncodeFrame(Frame{Type: typ, Seq: s.txSeq, Payload: payload}, true))
	return err
}

type inflight struct {
	seq    int64
	resync bool
	sentAt time.Time
}

func (n *Node) dial(ctx context.Context) (net.Conn, error) {
	d := net.Dialer{Timeout: 10 * time.Second, KeepAlive: 15 * time.Second}
	if n.cfg.TLS != nil {
		c := n.cfg.TLS.Clone()
		c.MinVersion = tls.VersionTLS13
		if c.ServerName == "" && !c.InsecureSkipVerify {
			h, _, err := net.SplitHostPort(n.cfg.Addr)
			if err == nil {
				c.ServerName = h
			}
		}
		td := tls.Dialer{NetDialer: &d, Config: c}
		return td.DialContext(ctx, "tcp", n.cfg.Addr)
	}
	return d.DialContext(ctx, "tcp", n.cfg.Addr)
}

func (n *Node) session(ctx context.Context) error {
	conn, err := n.dial(ctx)
	if err != nil {
		return err
	}
	n.mu.Lock()
	n.conn = conn
	reconnects := n.reconnect
	n.mu.Unlock()
	defer func() {
		conn.Close()
		n.mu.Lock()
		n.conn = nil
		n.mu.Unlock()
	}()
	s := &session{n: n, conn: conn}

	// Handshake (spec 6.1). Hello is the first frame.
	caps := []string{"no-compression", "max-payload=" + strconv.Itoa(n.cfg.MaxPayload), "goodbye"}
	if n.cfg.Window > 1 {
		caps = append(caps, "window="+strconv.Itoa(n.cfg.Window))
	}
	hello := Hello{NodeID: n.cfg.NodeID, NodeName: n.cfg.NodeName, Version: n.cfg.Version,
		Capabilities: caps, TimestampMs: time.Now().UnixMilli(), AuthToken: n.cfg.AuthToken}
	if err := s.send(MsgHello, EncodeHello(hello)); err != nil {
		return err
	}
	conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	var ack HelloAck
	for {
		f, err := ReadFrame(conn, MaxPayloadSize, true)
		if errors.Is(err, ErrBadCRC) {
			continue
		}
		if err != nil {
			return err
		}
		if f.Type == MsgHelloAck {
			if ack, err = DecodeHelloAck(f.Payload); err != nil {
				return err
			}
			break
		}
	}
	conn.SetReadDeadline(time.Time{})
	if !ack.Accepted {
		return fmt.Errorf("hello rejected: %s", ack.RejectReason)
	}
	window := 1
	for _, c := range ack.Capabilities {
		lc := strings.ToLower(c)
		if lc == "goodbye" {
			s.goodbye = true
		}
		if v, ok := strings.CutPrefix(lc, "window="); ok {
			if w, err := strconv.Atoi(v); err == nil && w >= 1 {
				window = min(w, n.cfg.Window)
			}
		}
	}
	hbEvery := time.Duration(ack.HeartbeatInterval) * time.Second
	if hbEvery < time.Second {
		hbEvery = 5 * time.Second
	}
	n.cfg.Logf("session established window=%d goodbye=%v", window, s.goodbye)
	connectedAt := time.Now().UnixMilli()

	// Reader goroutine.
	frames := make(chan Frame, 64)
	rerr := make(chan error, 1)
	go func() {
		for {
			f, err := ReadFrame(conn, MaxPayloadSize, true)
			if errors.Is(err, ErrBadCRC) {
				n.cfg.Logf("dropped frame with bad crc")
				continue
			}
			if err != nil {
				rerr <- err
				return
			}
			select {
			case frames <- f:
			case <-ctx.Done():
				return
			}
		}
	}()

	var (
		pending  []inflight
		lastSent int64 // highest sequence sent on this connection
		skip     int   // stale acks to ignore after go-back-N
	)
	// Start from the oldest batch still in the outbox (everything there is unacknowledged).
	lastSent = 0
	if b, _, _ := n.store.Stats(); n.cfg.CollapseAt > 0 && b >= int64(n.cfg.CollapseAt) {
		n.cfg.Logf("backlog of %d batches: sending resync baseline", b)
		if err := s.sendResync(&pending, &lastSent); err != nil {
			return err
		}
	}

	fill := func() error {
		for len(pending) < window {
			es, err := n.store.After(lastSent, 1)
			if err != nil {
				return err
			}
			if len(es) == 0 {
				return nil
			}
			if err := s.send(MsgTagDelta, es[0].Payload); err != nil {
				return err
			}
			pending = append(pending, inflight{seq: es[0].Seq, sentAt: time.Now()})
			lastSent = es[0].Seq
		}
		return nil
	}
	if err := fill(); err != nil {
		return err
	}

	hb := time.NewTicker(hbEvery)
	defer hb.Stop()
	chk := time.NewTicker(250 * time.Millisecond)
	defer chk.Stop()
	sendHB := func() error {
		b, by, _ := n.store.Stats()
		return s.send(MsgHeartbeat, EncodeHeartbeat(time.Now().UnixMilli(), b, 0, by, 0, connectedAt, reconnects))
	}
	if err := sendHB(); err != nil {
		return err
	}

	for {
		select {
		case <-ctx.Done():
			if s.goodbye {
				s.send(MsgGoodbye, EncodeGoodbye("service-stop"))
			}
			return nil
		case err := <-rerr:
			return err
		case <-n.wake:
			if err := fill(); err != nil {
				return err
			}
		case <-hb.C:
			if err := sendHB(); err != nil {
				return err
			}
		case <-chk.C:
			if len(pending) > 0 && time.Since(pending[0].sentAt) > n.cfg.AckTimeout {
				return errors.New("ack timeout")
			}
		case f := <-frames:
			if f.Flags&FlagCompressed != 0 {
				n.cfg.Logf("ignoring compressed frame (no-compression was offered)")
				continue
			}
			if f.Flags&FlagRequiresAck != 0 {
				if err := s.send(MsgAck, EncodeAck(f.Seq)); err != nil {
					return err
				}
			}
			switch f.Type {
			case MsgTagDeltaAck:
				a, err := DecodeTagDeltaAck(f.Payload)
				if err != nil {
					continue
				}
				if skip > 0 {
					skip--
					continue
				}
				if len(pending) == 0 {
					continue
				}
				head := pending[0]
				pending = pending[1:]
				if a.Accepted {
					if a.NodeSequence != head.seq {
						n.cfg.Logf("unexpected ack %d, expected %d", a.NodeSequence, head.seq)
					}
					if err := n.store.DeleteUpTo(head.seq); err != nil {
						return err
					}
				} else {
					// Go-back-N (spec 8.1.4): discard the rest of this window's acks and resend.
					skip = len(pending)
					pending = nil
					n.cfg.Logf("nack seq=%d expected=%d error=%q", a.NodeSequence, a.ExpectedSequence, a.Error)
					if a.ExpectedSequence >= 1 && n.store.Has(a.ExpectedSequence) {
						lastSent = a.ExpectedSequence - 1
					} else if err := s.sendResync(&pending, &lastSent); err != nil {
						return err
					}
				}
				if err := fill(); err != nil {
					return err
				}
			case MsgTagWriteCmd:
				cmd, err := DecodeWriteCmd(f.Payload)
				if err == nil {
					go s.handleWrite(cmd)
				}
			case MsgError:
				code, msg := DecodeError(f.Payload)
				n.cfg.Logf("peer error %d: %s", code, msg)
			default:
				// HeartbeatAck, Ack, Pong, SnapshotResp, master TagDelta and unknown types are ignored.
			}
		}
	}
}

// sendResync sends a full-state baseline with the highest outbox sequence (spec 8.4).
func (s *session) sendResync(pending *[]inflight, lastSent *int64) error {
	_, _, highest := s.n.store.Stats()
	if highest == 0 {
		return nil
	}
	payload := EncodeTagDelta(s.n.store.Latest(), time.Now().UnixMilli(), highest, true)
	if err := s.send(MsgTagDelta, payload); err != nil {
		return err
	}
	*pending = append(*pending, inflight{seq: highest, resync: true, sentAt: time.Now()})
	*lastSent = highest
	return nil
}

// handleWrite implements spec section 9.
func (s *session) handleWrite(c WriteCmd) {
	n := s.n
	n.cmdMu.Lock()
	defer n.cmdMu.Unlock()
	reply := func(st int) {
		s.send(MsgTagWriteAck, EncodeTagWriteAck(c.SeqRef, st, c.CommandID, c.HasCommand))
	}
	if c.QueryOnly {
		st := StatusUnknown
		if c.HasCommand {
			if v, ok := n.store.CommandStatus(c.CommandID); ok {
				st = v
			}
		}
		reply(st)
		return
	}
	if c.HasCommand {
		if v, ok := n.store.CommandStatus(c.CommandID); ok {
			reply(v) // already seen: never execute twice
			return
		}
	}
	if c.ExpiresAtMs > 0 && time.Now().UnixMilli() > c.ExpiresAtMs {
		if c.HasCommand {
			n.store.SetCommandStatus(c.CommandID, StatusExpired)
		}
		reply(StatusExpired)
		return
	}
	if c.HasCommand {
		if err := n.store.SetCommandStatus(c.CommandID, StatusUnknown); err != nil {
			reply(StatusFailed)
			return
		}
	}
	st := StatusFailed
	if n.cfg.OnWrite != nil {
		err := n.cfg.OnWrite(c.TagID, c.TagName, c.DataType, DecodeValue(c.DataType, c.ValueBytes))
		switch {
		case err == nil:
			st = StatusSucceeded
		case errors.Is(err, ErrWriteUnknown):
			st = StatusUnknown
		}
	}
	if c.HasCommand {
		n.store.SetCommandStatus(c.CommandID, st)
	}
	reply(st)
}
