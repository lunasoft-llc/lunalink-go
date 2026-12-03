package lunalink

import (
	"context"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// fakeMaster is a minimal master following spec 6 and 8.2, used to test the node offline.
type fakeMaster struct {
	t        *testing.T
	ln       net.Listener
	caps     []string
	mu       sync.Mutex
	last     int64
	hasLast  bool
	got      []int64 // processed sequences in order
	resyncs  int
	dups     int
	hellos   []Hello
	goodbyes int
	acks     [][]byte // TagWriteAck payloads
	conns    []net.Conn
	dropNext int // drop the connection after processing this many more batches (0 = never)
	failOnce int64
	wg       sync.WaitGroup
}

func newFakeMaster(t *testing.T, caps ...string) *fakeMaster {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	m := &fakeMaster{t: t, ln: ln, caps: caps}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			m.mu.Lock()
			m.conns = append(m.conns, c)
			m.mu.Unlock()
			go m.serve(c)
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		m.mu.Lock()
		for _, c := range m.conns {
			c.Close()
		}
		m.mu.Unlock()
	})
	return m
}

func (m *fakeMaster) addr() string { return m.ln.Addr().String() }

func (m *fakeMaster) send(c net.Conn, seq *uint32, typ byte, payload []byte) {
	*seq++
	c.Write(EncodeFrame(Frame{Type: typ, Seq: *seq, Payload: payload}, true))
}

func (m *fakeMaster) serve(c net.Conn) {
	defer c.Close()
	var tx uint32
	for {
		f, err := ReadFrame(c, MaxPayloadSize, true)
		if err != nil {
			return
		}
		switch f.Type {
		case MsgHello:
			v, _ := Decode(f.Payload)
			a := v.([]any)
			m.mu.Lock()
			m.hellos = append(m.hellos, Hello{NodeID: fStr(a, 0), Capabilities: fStrs(a, 3)})
			m.mu.Unlock()
			e := &Encoder{}
			e.Array(7)
			e.Str(fStr(a, 0))
			e.Int(time.Now().UnixMilli())
			e.Int(1)
			e.Bool(true)
			e.Nil()
			e.Array(len(m.caps))
			for _, s := range m.caps {
				e.Str(s)
			}
			e.Array(1)
			e.Int(1)
			m.send(c, &tx, MsgHelloAck, e.B)
		case MsgTagDelta:
			v, _ := Decode(f.Payload)
			a := v.([]any)
			s, resync := fInt(a, 2), fBool(a, 3)
			ack := TagDeltaAck{NodeSequence: s}
			m.mu.Lock()
			switch {
			case s <= 0:
				ack.ExpectedSequence = 1
			case !m.hasLast || s == m.last+1 || (s > m.last+1 && resync):
				if resync {
					m.resyncs++
				}
				if m.failOnce == s {
					m.failOnce = 0
					ack.ExpectedSequence = m.last + 1
					ack.Error = "forced"
					break
				}
				m.hasLast, m.last = true, s
				m.got = append(m.got, s)
				ack.Accepted, ack.ExpectedSequence = true, s+1
			case s <= m.last:
				m.dups++
				ack.Accepted, ack.Duplicate, ack.ExpectedSequence = true, true, m.last+1
			default:
				ack.ExpectedSequence, ack.Error = m.last+1, "gap"
			}
			drop := false
			if m.dropNext > 0 && ack.Accepted && !ack.Duplicate {
				m.dropNext--
				drop = m.dropNext == 0
			}
			m.mu.Unlock()
			e := &Encoder{}
			e.Array(5)
			e.Int(ack.NodeSequence)
			e.Bool(ack.Accepted)
			e.Int(ack.ExpectedSequence)
			e.Bool(ack.Duplicate)
			if ack.Error == "" {
				e.Nil()
			} else {
				e.Str(ack.Error)
			}
			m.send(c, &tx, MsgTagDeltaAck, e.B)
			if drop {
				return
			}
		case MsgTagWriteAck:
			m.mu.Lock()
			m.acks = append(m.acks, f.Payload)
			m.mu.Unlock()
		case MsgGoodbye:
			m.mu.Lock()
			m.goodbyes++
			m.mu.Unlock()
			return
		}
	}
}

func (m *fakeMaster) processed() []int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]int64{}, m.got...)
}

func waitFor(t *testing.T, what string, d time.Duration, f func() bool) {
	t.Helper()
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		if f() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

var tagA, _ = ParseGUID("00112233-4455-6677-8899-aabbccddeeff")

func startNode(t *testing.T, addr, db string, window int, h WriteHandler) (*Node, context.CancelFunc, chan struct{}) {
	n, err := NewNode(Config{Addr: addr, NodeID: "n1", StorePath: db, Window: window,
		ReconnectDelay: 50 * time.Millisecond, AckTimeout: 2 * time.Second, OnWrite: h, Logf: t.Logf})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { n.Run(ctx); close(done) }()
	return n, cancel, done
}

func publishN(t *testing.T, n *Node, from, to int) {
	for i := from; i <= to; i++ {
		if err := n.Publish([]Item{{TagID: tagA, DataType: TypeInt32, Value: i}}); err != nil {
			t.Fatal(err)
		}
	}
}

func assertSeq(t *testing.T, got []int64, n int) {
	t.Helper()
	if len(got) != n {
		t.Fatalf("processed %d batches, want %d", len(got), n)
	}
	for i, s := range got {
		if s != int64(i+1) {
			t.Fatalf("out of order at %d: %v", i, got)
		}
	}
}

func TestStopAndWaitAndGoodbye(t *testing.T) {
	m := newFakeMaster(t, "caps-v1", "goodbye")
	n, cancel, done := startNode(t, m.addr(), filepath.Join(t.TempDir(), "n.db"), 1, nil)
	defer n.Close()
	publishN(t, n, 1, 50)
	waitFor(t, "50 batches", 5*time.Second, func() bool { return len(m.processed()) == 50 })
	assertSeq(t, m.processed(), 50)
	waitFor(t, "outbox empty", 2*time.Second, func() bool { b, _, _ := n.Store().Stats(); return b == 0 })
	cancel()
	<-done
	waitFor(t, "goodbye", time.Second, func() bool { m.mu.Lock(); defer m.mu.Unlock(); return m.goodbyes == 1 })
}

func TestWindowAndReconnect(t *testing.T) {
	m := newFakeMaster(t, "caps-v1", "window=8")
	m.dropNext = 37 // master closes the connection after the 37th batch
	n, cancel, done := startNode(t, m.addr(), filepath.Join(t.TempDir(), "n.db"), 16, nil)
	defer n.Close()
	defer func() { cancel(); <-done }()
	publishN(t, n, 1, 120)
	waitFor(t, "120 batches", 10*time.Second, func() bool { return len(m.processed()) == 120 })
	assertSeq(t, m.processed(), 120)
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.hellos) < 2 {
		t.Fatalf("expected a reconnect, hellos=%d", len(m.hellos))
	}
	found := false
	for _, c := range m.hellos[0].Capabilities {
		if c == "window=16" {
			found = true
		}
	}
	if !found {
		t.Fatalf("window not offered: %v", m.hellos[0].Capabilities)
	}
}

func TestGoBackNOnNack(t *testing.T) {
	m := newFakeMaster(t, "caps-v1", "window=8")
	m.failOnce = 5 // master rejects batch 5 once, later batches of the window arrive as gaps
	n, cancel, done := startNode(t, m.addr(), filepath.Join(t.TempDir(), "n.db"), 8, nil)
	defer n.Close()
	defer func() { cancel(); <-done }()
	// Publish quickly so several batches are in flight.
	publishN(t, n, 1, 30)
	waitFor(t, "30 batches", 10*time.Second, func() bool { return len(m.processed()) == 30 })
	assertSeq(t, m.processed(), 30)
}

func TestRestartKeepsSequenceAndOutbox(t *testing.T) {
	db := filepath.Join(t.TempDir(), "n.db")
	// Offline: nothing listens, batches pile up durably.
	n, err := NewNode(Config{Addr: "127.0.0.1:1", NodeID: "n1", StorePath: db})
	if err != nil {
		t.Fatal(err)
	}
	publishN(t, n, 1, 5)
	n.Close()
	m := newFakeMaster(t, "caps-v1")
	n2, cancel, done := startNode(t, m.addr(), db, 1, nil)
	defer n2.Close()
	defer func() { cancel(); <-done }()
	publishN(t, n2, 6, 7)
	waitFor(t, "7 batches", 5*time.Second, func() bool { return len(m.processed()) == 7 })
	assertSeq(t, m.processed(), 7)
}

func TestResyncBaselineOnGap(t *testing.T) {
	db := filepath.Join(t.TempDir(), "n.db")
	m := newFakeMaster(t, "caps-v1")
	// The master has seen nothing newer than sequence 0 and expects 1, but the node no longer
	// holds batches 1 to 4 (retention expired): it must send a resync baseline.
	m.mu.Lock()
	m.hasLast, m.last = true, 0
	m.mu.Unlock()
	n, err := NewNode(Config{Addr: m.addr(), NodeID: "n1", StorePath: db, ReconnectDelay: 50 * time.Millisecond, Logf: t.Logf})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	publishN(t, n, 1, 10)
	// Drop batches 1..4 from the outbox (retention expiry) while the master expects 1.
	n.Store().DeleteUpTo(4)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { n.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()
	waitFor(t, "baseline processed", 5*time.Second, func() bool { return len(m.processed()) > 0 })
	waitFor(t, "outbox empty", 5*time.Second, func() bool { b, _, _ := n.Store().Stats(); return b == 0 })
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.resyncs != 1 {
		t.Fatalf("resyncs = %d", m.resyncs)
	}
	if m.last != 10 {
		t.Fatalf("master last = %d, want 10", m.last)
	}
}

func TestWriteIdempotency(t *testing.T) {
	m := newFakeMaster(t, "caps-v1")
	var mu sync.Mutex
	execs := 0
	n, cancel, done := startNode(t, m.addr(), filepath.Join(t.TempDir(), "n.db"), 1,
		func(tag GUID, name string, dt int, v any) error { mu.Lock(); execs++; mu.Unlock(); return nil })
	defer n.Close()
	defer func() { cancel(); <-done }()
	waitFor(t, "hello", 2*time.Second, func() bool { m.mu.Lock(); defer m.mu.Unlock(); return len(m.hellos) == 1 })
	val, _ := EncodeValue(TypeFloat64, 1.5)
	cmd := func(seqRef uint32, id string, expires int64, query bool) []byte {
		e := &Encoder{}
		e.Array(8)
		e.Uint(uint64(seqRef))
		e.Bin(tagA.Wire())
		e.Bin(val)
		e.Uint(TypeFloat64)
		e.Nil()
		e.Str(id)
		e.Int(expires)
		e.Bool(query)
		return e.B
	}
	var tx uint32
	send := func(p []byte) {
		m.mu.Lock()
		c := m.conns[len(m.conns)-1]
		m.mu.Unlock()
		m.send(c, &tx, MsgTagWriteCmd, p)
	}
	status := func(i int) (int64, bool) {
		m.mu.Lock()
		defer m.mu.Unlock()
		v, _ := Decode(m.acks[i])
		a := v.([]any)
		return fInt(a, 4), fBool(a, 1)
	}
	future := time.Now().Add(time.Minute).UnixMilli()
	send(cmd(1, "c1", future, false))
	send(cmd(2, "c1", future, false)) // retry after reconnect: must not execute again
	send(cmd(3, "c1", future, true))  // query only
	send(cmd(4, "c2", 1, false))      // already expired
	send(cmd(5, "nope", future, true))
	waitFor(t, "5 acks", 3*time.Second, func() bool { m.mu.Lock(); defer m.mu.Unlock(); return len(m.acks) == 5 })
	// Handlers run concurrently, so find acks by SeqRef.
	got := map[uint32]int64{}
	m.mu.Lock()
	for _, p := range m.acks {
		v, _ := Decode(p)
		a := v.([]any)
		got[uint32(fInt(a, 0))] = fInt(a, 4)
	}
	m.mu.Unlock()
	if got[1] != StatusSucceeded || got[2] != StatusSucceeded || got[3] != StatusSucceeded || got[4] != StatusExpired || got[5] != StatusUnknown {
		t.Fatalf("statuses %v", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if execs != 1 {
		t.Fatalf("executed %d times, want 1", execs)
	}
	_ = status
	// The result survives a restart of the store.
	n.Close()
	st, err := OpenStore(filepath.Join(filepath.Dir(n.cfg.StorePath), "n.db"))
	if err == nil {
		defer st.Close()
		if s, ok := st.CommandStatus("c1"); !ok || s != StatusSucceeded {
			t.Fatalf("persisted status %d %v", s, ok)
		}
	}
}
