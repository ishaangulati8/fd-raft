package fdraft

import (
	"context"
	"errors"
	"io"
	"net"
	"net/rpc"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestListenAddr(t *testing.T) {
	cases := map[string]string{
		"155.98.38.121:3001": ":3001",
		"localhost:8000":     ":8000",
		"[::1]:9000":         ":9000",
	}
	for in, want := range cases {
		if got, err := listenAddr(in); err != nil || got != want {
			t.Errorf("listenAddr(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	if _, err := listenAddr("no-port"); err == nil {
		t.Error("listenAddr without a port returned no error")
	}
}

// newTestServer starts a single-node server on a loopback port.
func newTestServer(t *testing.T) *Server {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	nodes := []Node{{Id: 0, Address: ln.Addr().String()}}
	s := newServer(0, 0, Config{Nodes: nodes}, newTestPersister(t, 0), ln, -1)
	return s
}

func TestServeStopsOnKill(t *testing.T) {
	s := newTestServer(t)
	done := make(chan struct{})
	go func() { s.serve(); close(done) }()
	s.Kill()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("serve did not return after Kill")
	}
}

// newCaller returns a Server (not serving) whose peer 1 is at addr.
func newCaller(addr string) *Server {
	s := &Server{id: 0}
	s.setPeers([]Node{{Id: 0}, {Id: 1, Address: addr}})
	return s
}

func TestCallRoundTripAndKilledPeer(t *testing.T) {
	target := newTestServer(t)
	go target.serve()
	caller := newCaller(target.listener.Addr().String())

	reply := &RequestVoteReply{}
	if !caller.Call(1, "Raft.RequestVote", &RequestVoteArgs{Term: 1, CandidateId: 0}, reply) {
		t.Fatal("Call to live peer failed")
	}
	if !reply.VoteGranted || reply.Term != 1 {
		t.Fatalf("reply = %+v, want vote granted in term 1", reply)
	}
	if caller.peer(1).client.Load() == nil {
		t.Fatal("connection was not cached")
	}

	// A stopped KV server still answers on the open connection, with
	// errKilled. That is final: no retries, and the healthy connection is kept.
	conn := caller.peer(1).client.Load()
	target.Proxy.kvServer.Kill()
	defer target.Kill()
	start := time.Now()
	if caller.Call(1, "Raft.RequestVote", &RequestVoteArgs{Term: 2, CandidateId: 0}, &RequestVoteReply{}) {
		t.Fatal("Call to killed peer succeeded")
	}
	if d := time.Since(start); d > 20*time.Millisecond { // the retry path sleeps >= 30ms
		t.Fatalf("Call took %v; a server error should not be retried", d)
	}
	if caller.peer(1).client.Load() != conn {
		t.Fatal("healthy connection was dropped after a server error")
	}
}

// Server.Kill closes its connections as a crash would: a peer's cached
// connection breaks and is dropped, and the killed server stops calling out.
func TestKillClosesConnections(t *testing.T) {
	target := newTestServer(t)
	go target.serve()
	caller := newCaller(target.listener.Addr().String())
	if !caller.Call(1, "Raft.RequestVote", &RequestVoteArgs{Term: 1}, &RequestVoteReply{}) {
		t.Fatal("Call to live peer failed")
	}

	// target calls out to the caller too, so it holds an outgoing connection.
	callerLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer callerLn.Close()
	target.setPeers([]Node{{Id: 0}, {Id: 1, Address: callerLn.Addr().String()}})
	out := target.peer(1)

	target.Kill()
	if caller.Call(1, "Raft.RequestVote", &RequestVoteArgs{Term: 2}, &RequestVoteReply{}) {
		t.Fatal("Call to killed server succeeded")
	}
	if caller.peer(1).client.Load() != nil {
		t.Fatal("broken connection to the killed server is still cached")
	}
	if !out.closed {
		t.Fatal("killed server's outgoing peer connection was not closed")
	}
	if target.Call(1, "Raft.RequestVote", &RequestVoteArgs{}, &RequestVoteReply{}) {
		t.Fatal("killed server could still call a peer")
	}
}

func TestCallUnreachablePeerFailsFast(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close() // nothing listens here any more

	caller := newCaller(addr)
	start := time.Now()
	if caller.Call(1, "Raft.RequestVote", &RequestVoteArgs{}, &RequestVoteReply{}) {
		t.Fatal("Call to unreachable peer succeeded")
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Call took %v to give up", d)
	}
}

func TestCallUnknownPeer(t *testing.T) {
	caller := newCaller("127.0.0.1:1")
	if caller.Call(7, "Raft.RequestVote", &RequestVoteArgs{}, &RequestVoteReply{}) {
		t.Fatal("Call to peer outside the config succeeded")
	}
}

func TestProxyRejectsWhenKilled(t *testing.T) {
	s := newTestServer(t)
	s.Kill()
	if err := s.Proxy.RequestVote(&RequestVoteArgs{}, &RequestVoteReply{}); err != errKilled {
		t.Errorf("RequestVote err = %v, want errKilled", err)
	}
	if err := s.Proxy.AppendEntries(&AppendEntriesArgs{}, &AppendEntriesReply{}); err != errKilled {
		t.Errorf("AppendEntries err = %v, want errKilled", err)
	}
	if err := s.Proxy.InstallSnapshot(&InstallSnapshotArgs{}, &InstallSnapshotReply{}); err != errKilled {
		t.Errorf("InstallSnapshot err = %v, want errKilled", err)
	}
	if err := s.Proxy.Get(&GetArgs{}, &GetReply{}); err != errKilled {
		t.Errorf("Get err = %v, want errKilled", err)
	}
	if err := s.Proxy.PutAppend(&PutAppendArgs{}, &PutAppendReply{}); err != errKilled {
		t.Errorf("PutAppend err = %v, want errKilled", err)
	}
}

func TestProxyDebugHelpers(t *testing.T) {
	s := newTestServer(t)
	defer s.Kill()
	if id := s.Proxy.GetLeaderId(); id != NULL_VALUE {
		t.Errorf("GetLeaderId = %d, want %d", id, NULL_VALUE)
	}
	if q := s.Proxy.GetCommitQuorum(); len(q) != 0 {
		t.Errorf("GetCommitQuorum = %v, want []", q)
	}
}

// Callers that pile up behind a slow, failing dial share its result instead of
// each dialling in turn; a later retry (after dialBackoff) dials again.
func TestPeerConnCoalescesFailedDials(t *testing.T) {
	var dials atomic.Int32
	p := &peerConn{addr: "unreachable", dial: func(string) (net.Conn, error) {
		dials.Add(1)
		time.Sleep(100 * time.Millisecond) // stand-in for a blackholed host
		return nil, errors.New("dial timeout")
	}}

	const callers = 20
	var wg sync.WaitGroup
	start := time.Now()
	for range callers {
		wg.Go(func() {
			if c, _, err := p.get(); err == nil || c != nil {
				t.Errorf("get() = %v, %v; want error", c, err)
			}
		})
	}
	wg.Wait()

	if n := dials.Load(); n != 1 {
		t.Fatalf("%d concurrent callers made %d dials, want 1", callers, n)
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("callers took %v; they should share one 100ms dial", d)
	}

	time.Sleep(dialBackoff + time.Millisecond)
	p.get()
	if n := dials.Load(); n != 2 {
		t.Fatalf("retry after backoff made %d total dials, want 2", n)
	}
}

func TestPeerConnSharesOneConnection(t *testing.T) {
	target := newTestServer(t)
	go target.serve()
	defer target.Kill()
	p := &peerConn{addr: target.listener.Addr().String(), dial: dialTCP}

	var wg sync.WaitGroup
	clients := make([]*rpc.Client, 20)
	for i := range clients {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			clients[i], _, _ = p.get()
		}(i)
	}
	wg.Wait()
	for _, c := range clients {
		if c == nil || c != clients[0] {
			t.Fatal("concurrent callers got different or nil connections")
		}
	}
	p.drop(clients[0])
	if p.client.Load() != nil {
		t.Fatal("drop did not clear the connection")
	}
	p.drop(clients[0]) // dropping a stale connection again is a no-op
}

// peer returns the current peerConn for id (test helper).
func (s *Server) peer(id int) *peerConn { return (*s.peers.Load())[id] }

func TestSetPeersExcludesSelf(t *testing.T) {
	s := &Server{id: 1}
	s.setPeers([]Node{{Id: 0, Address: "a:1"}, {Id: 1, Address: "b:1"}, {Id: 2, Address: "c:1"}})
	if s.peer(1) != nil || s.peer(0) == nil || s.peer(2) == nil {
		t.Fatalf("peers = %v, want 0 and 2 only", *s.peers.Load())
	}
	if s.Call(1, "Raft.RequestVote", &RequestVoteArgs{}, &RequestVoteReply{}) {
		t.Fatal("Call to self succeeded")
	}
}

// Reconfiguration keeps connections to unchanged peers, retires removed or
// re-addressed ones, and supports non-contiguous ids.
func TestSetPeersReconfiguration(t *testing.T) {
	target := newTestServer(t)
	go target.serve()
	defer target.Kill()
	addr := target.listener.Addr().String()

	s := &Server{id: 0}
	s.setPeers([]Node{{Id: 0}, {Id: 1, Address: addr}, {Id: 2, Address: "127.0.0.1:1"}, {Id: 3, Address: "127.0.0.1:2"}})
	if !s.Call(1, "Raft.RequestVote", &RequestVoteArgs{Term: 1}, &RequestVoteReply{}) {
		t.Fatal("initial call failed")
	}
	kept, removed, moved := s.peer(1), s.peer(2), s.peer(3)
	conn := kept.client.Load()

	// remove node 2, move node 3, add node 4: ids are no longer contiguous
	s.setPeers([]Node{{Id: 0}, {Id: 1, Address: addr}, {Id: 3, Address: "127.0.0.1:3"}, {Id: 4, Address: "127.0.0.1:4"}})

	if s.peer(1) != kept || kept.client.Load() != conn {
		t.Fatal("unchanged peer lost its connection")
	}
	if s.peer(2) != nil {
		t.Fatal("removed peer still present")
	}
	if s.peer(3) == moved || s.peer(3).addr != "127.0.0.1:3" {
		t.Fatal("re-addressed peer was not replaced")
	}
	if s.peer(4) == nil {
		t.Fatal("added peer missing")
	}
	for name, p := range map[string]*peerConn{"removed": removed, "moved": moved} {
		if _, _, err := p.get(); !errors.Is(err, errPeerRemoved) {
			t.Errorf("%s peer get() err = %v, want errPeerRemoved", name, err)
		}
	}
	if s.Call(2, "Raft.RequestVote", &RequestVoteArgs{}, &RequestVoteReply{}) {
		t.Fatal("Call to removed peer succeeded")
	}
}

// A call holding a peer that gets removed fails fast and never redials it.
func TestRemovedPeerIsNotRedialled(t *testing.T) {
	target := newTestServer(t)
	go target.serve()
	defer target.Kill()

	s := newCaller(target.listener.Addr().String())
	if !s.Call(1, "Raft.RequestVote", &RequestVoteArgs{Term: 1}, &RequestVoteReply{}) {
		t.Fatal("initial call failed")
	}
	p := s.peer(1)
	var dials atomic.Int32
	p.dialMu.Lock()
	p.dial = func(addr string) (net.Conn, error) { dials.Add(1); return dialTCP(addr) }
	p.dialMu.Unlock()

	s.setPeers([]Node{{Id: 0}})
	if p.client.Load() != nil {
		t.Fatal("removed peer's connection was not closed")
	}
	start := time.Now()
	if _, _, err := p.get(); !errors.Is(err, errPeerRemoved) {
		t.Fatalf("get() err = %v, want errPeerRemoved", err)
	}
	if dials.Load() != 0 {
		t.Fatal("removed peer was redialled")
	}
	if time.Since(start) > 50*time.Millisecond {
		t.Fatal("removed peer did not fail fast")
	}
}

// slowService is an RPC handler that takes delay to answer and counts calls.
type slowService struct {
	delay time.Duration
	calls atomic.Int32
}

func (s *slowService) Sleep(args *int, reply *int) error {
	s.calls.Add(1)
	time.Sleep(s.delay)
	*reply = *args
	return nil
}

// An attempt the caller gives up on returns at once, is not retried in the
// background, and leaves the (healthy, merely slow) connection in place.
func TestCallContextAbandonsSlowCall(t *testing.T) {
	target := newTestServer(t)
	svc := &slowService{delay: 200 * time.Millisecond}
	target.rpc.RegisterName("Slow", svc)
	go target.serve()
	defer target.Kill()
	caller := newCaller(target.listener.Addr().String())

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	var reply int
	if caller.CallContext(ctx, 1, "Slow.Sleep", 7, &reply) {
		t.Fatal("call succeeded despite timing out")
	}
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Fatalf("CallContext returned after %v, want ~30ms", d)
	}
	conn := caller.peer(1).client.Load()
	if conn == nil {
		t.Fatal("slow connection was dropped")
	}

	time.Sleep(2 * svc.delay) // long enough for any background retry to land
	if n := svc.calls.Load(); n != 1 {
		t.Fatalf("handler ran %d times, want 1 (abandoned call was retried)", n)
	}
	// the connection is still usable
	var r int
	if !caller.Call(1, "Slow.Sleep", 9, &r) || r != 9 || caller.peer(1).client.Load() != conn {
		t.Fatal("connection unusable after an abandoned call")
	}
}

// Cancellation also cuts short the retry loop for transport failures.
func TestCallContextStopsRetryingWhenCancelled(t *testing.T) {
	caller := newCaller("unreachable")
	var dials atomic.Int32
	p := caller.peer(1)
	p.dial = func(string) (net.Conn, error) {
		dials.Add(1)
		return nil, errors.New("connection refused")
	}

	// Without a deadline every attempt dials.
	if caller.Call(1, "Raft.RequestVote", &RequestVoteArgs{}, &RequestVoteReply{}) {
		t.Fatal("call to unreachable peer succeeded")
	}
	if n := dials.Load(); n != maxCallAttempts {
		t.Fatalf("uncancelled call dialled %d times, want %d", n, maxCallAttempts)
	}

	// A deadline inside the first backoff (6ms) stops after one attempt.
	dials.Store(0)
	time.Sleep(dialBackoff) // let the cached dial failure expire
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Millisecond)
	defer cancel()
	if caller.CallContext(ctx, 1, "Raft.RequestVote", &RequestVoteArgs{}, &RequestVoteReply{}) {
		t.Fatal("call to unreachable peer succeeded")
	}
	time.Sleep(50 * time.Millisecond)
	if n := dials.Load(); n != 1 {
		t.Fatalf("cancelled call dialled %d times, want 1", n)
	}
}

func TestCallContextAlreadyCancelled(t *testing.T) {
	caller := newCaller("unreachable")
	var dials atomic.Int32
	caller.peer(1).dial = func(string) (net.Conn, error) { dials.Add(1); return nil, errors.New("x") }
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if caller.CallContext(ctx, 1, "Raft.RequestVote", &RequestVoteArgs{}, &RequestVoteReply{}) || dials.Load() != 0 {
		t.Fatal("cancelled context still attempted the call")
	}
}

// stuckPeer accepts connections but never reads, so a large enough request
// fills the TCP buffers and the sender's write blocks, as with a blackholed
// host.
func stuckPeer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var conns []net.Conn
	var mu sync.Mutex
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		for _, c := range conns {
			c.Close()
		}
		mu.Unlock()
	})
	return ln.Addr().String()
}

// A write to a peer that stops reading fails after the write timeout and the
// connection is dropped, instead of blocking the caller (and every call queued
// behind it) until TCP keepalive gives up.
func TestStuckWriteBreaksConnection(t *testing.T) {
	caller := newCaller(stuckPeer(t))
	p := caller.peer(1)
	p.dial = func(addr string) (net.Conn, error) {
		conn, err := net.DialTimeout("tcp", addr, dialTimeout)
		if err != nil {
			return nil, err
		}
		return deadlineConn{Conn: conn, timeout: 100 * time.Millisecond}, nil
	}
	big := make([]byte, 64<<20) // far larger than the loopback socket buffers

	done := make(chan bool, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		var reply int
		done <- caller.CallContext(ctx, 1, "Slow.Sleep", big, &reply)
	}()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("call to a peer that never reads succeeded")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("call blocked on a write that could not progress")
	}
	// The failed write broke the connection even though ctx had expired by
	// then; it must not stay cached.
	if p.client.Load() != nil {
		t.Fatal("broken connection still cached")
	}
}

func TestDeadlineConnPassesNormalWrites(t *testing.T) {
	target := newTestServer(t)
	go target.serve()
	defer target.Kill()
	caller := newCaller(target.listener.Addr().String())
	conn, err := dialTCP(target.listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	if _, ok := conn.(deadlineConn); !ok {
		t.Fatalf("dialTCP returned %T, want deadlineConn", conn)
	}
	if !caller.Call(1, "Raft.RequestVote", &RequestVoteArgs{Term: 1}, &RequestVoteReply{}) {
		t.Fatal("normal call failed through deadlineConn")
	}
}

// A node killed while a handler runs must not send that handler's reply: the
// state it reports (here, a granted vote) may never have reached disk.
func TestHandlerKilledMidWriteSendsNoReply(t *testing.T) {
	s := newTestServer(t)
	defer s.Kill()
	rf := s.Proxy.kvServer.rf
	ps := rf.persister

	ps.mu.Lock() // the handler's write will wait here
	errc := make(chan error, 1)
	reply := &RequestVoteReply{}
	go func() { errc <- s.Proxy.RequestVote(&RequestVoteArgs{Term: 1, CandidateId: 1}, reply) }()
	waitFor(t, 2*time.Second, "vote granted in memory", func() bool {
		rf.mu.Lock()
		defer rf.mu.Unlock()
		return rf.VotedFor == 1
	})
	// What Kill does, in its order, while the write is still waiting:
	// mark the node dead, then close the persister (the write is dropped).
	atomic.StoreInt32(&s.Proxy.kvServer.dead, 1)
	atomic.StoreInt32(&rf.dead, 1)
	ps.closed = true
	ps.mu.Unlock()

	if err := <-errc; err != errKilled {
		t.Fatalf("RequestVote returned %v (VoteGranted=%v) after its write was dropped; want errKilled",
			err, reply.VoteGranted)
	}
}

// silentListener accepts connections and reads requests but never answers,
// like a hung process whose kernel still accepts data.
func silentListener(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { conn.Close() })
			go io.Copy(io.Discard, conn)
		}
	}()
	return ln.Addr().String()
}

// A connection whose calls keep timing out is dropped after
// maxConsecutiveTimeouts, so the next call redials instead of queueing more
// requests on a stream nobody reads.
func TestCallDropsConnectionAfterRepeatedTimeouts(t *testing.T) {
	caller := newCaller(silentListener(t))
	p := caller.peer(1)
	for i := 1; i <= maxConsecutiveTimeouts; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		if caller.CallContext(ctx, 1, "Raft.RequestVote", &RequestVoteArgs{}, &RequestVoteReply{}) {
			t.Fatal("call to a silent peer succeeded")
		}
		cancel()
		if dropped := p.client.Load() == nil; dropped != (i == maxConsecutiveTimeouts) {
			t.Fatalf("after %d timeouts: connection dropped = %v", i, dropped)
		}
	}
}

// countDials makes caller's peer 1 count its dials.
func countDials(caller *Server) *atomic.Int32 {
	dials := new(atomic.Int32)
	p := caller.peer(1)
	dial := p.dial
	p.dial = func(addr string) (net.Conn, error) {
		dials.Add(1)
		return dial(addr)
	}
	return dials
}

func refuseDial(string) (net.Conn, error) { return nil, errors.New("connection refused") }

func callOnce(caller *Server) bool {
	return caller.CallOnceContext(context.Background(), 1, "Raft.RequestVote",
		&RequestVoteArgs{Term: 1}, &RequestVoteReply{})
}

// The caller has its own retry loop, so a dead peer is dialled only once.
func TestCallOnceDialsDeadPeerOnce(t *testing.T) {
	caller := newCaller("unreachable")
	caller.peer(1).dial = refuseDial
	dials := countDials(caller)
	if callOnce(caller) {
		t.Fatal("call to unreachable peer succeeded")
	}
	if n := dials.Load(); n != 1 {
		t.Fatalf("dialled %d times, want 1", n)
	}
}

// A connection left over from before a peer restart costs one redial, not a
// failed call.
func TestCallOnceRedialsStaleConnection(t *testing.T) {
	target := newTestServer(t)
	go target.serve()
	defer target.Kill()
	caller := newCaller(target.listener.Addr().String())
	defer caller.setPeers(nil)
	dials := countDials(caller)
	if !callOnce(caller) {
		t.Fatal("first call failed")
	}
	caller.peer(1).client.Load().Close()
	if !callOnce(caller) {
		t.Fatal("call on a stale connection was not retried")
	}
	if n := dials.Load(); n != 2 {
		t.Fatalf("dialled %d times, want 2", n)
	}
}

func TestCallOnceStaleConnectionToDeadPeer(t *testing.T) {
	target := newTestServer(t)
	go target.serve()
	defer target.Kill()
	caller := newCaller(target.listener.Addr().String())
	if !callOnce(caller) {
		t.Fatal("first call failed")
	}
	caller.peer(1).client.Load().Close()
	caller.peer(1).dial = refuseDial
	dials := countDials(caller)
	if callOnce(caller) {
		t.Fatal("call to dead peer succeeded")
	}
	if n := dials.Load(); n != 1 {
		t.Fatalf("redialled %d times, want 1", n)
	}
}
