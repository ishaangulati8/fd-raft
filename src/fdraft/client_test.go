package fdraft

import (
	"errors"
	"net"
	"net/rpc"
	"sync"
	"testing"
	"time"
)

// fakeKV answers KVServer.Get with a fixed value, or with an error from the
// handler itself when fail is set.
type fakeKV struct {
	value string
	fail  bool

	mu      sync.Mutex
	replies []Err // answered first, one per call, before the default OK
	puts    int
}

func (f *fakeKV) next() Err {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.replies) == 0 {
		return OK
	}
	e := f.replies[0]
	f.replies = f.replies[1:]
	return e
}

func (f *fakeKV) Get(args *GetArgs, reply *GetReply) error {
	if f.fail {
		return errors.New("handler error")
	}
	reply.Err = f.next()
	if reply.Err == OK {
		reply.Value = f.value
	}
	return nil
}

func (f *fakeKV) PutAppend(args *PutAppendArgs, reply *PutAppendReply) error {
	reply.Err = f.next()
	if reply.Err == OK {
		f.mu.Lock()
		f.puts++
		f.mu.Unlock()
	}
	return nil
}

// serveFakeKV serves f on addr ("127.0.0.1:0" for any port) until the
// returned listener's closeConns, which also drops its open connections.
func serveFakeKV(t *testing.T, addr string, f *fakeKV) *trackingListener {
	t.Helper()
	var ln net.Listener
	waitFor(t, 5*time.Second, "listen on "+addr, func() bool {
		var err error
		ln, err = net.Listen("tcp", addr)
		return err == nil
	})
	tl := &trackingListener{Listener: ln}
	srv := rpc.NewServer()
	if err := srv.RegisterName("KVServer", f); err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			conn, err := tl.Accept()
			if err != nil {
				return
			}
			go srv.ServeConn(conn)
		}
	}()
	t.Cleanup(func() { tl.Close(); tl.closeConns() })
	return tl
}

func singleNodeClerk(addr string) *Clerk {
	return &Clerk{servers: map[int]*rpc.Client{}, me: Nrand(), opId: 1,
		config: Config{Nodes: []Node{{Id: 0, Address: addr}}}}
}

// A Clerk whose connection broke (the server crashed) must reach the server
// again once it is back, instead of failing forever on the dead connection.
func TestClerkReconnectsAfterServerRestart(t *testing.T) {
	ln := serveFakeKV(t, "127.0.0.1:0", &fakeKV{value: "first"})
	addr := ln.Addr().String()
	ck := singleNodeClerk(addr)

	var reply GetReply
	if !ck.Call(0, "KVServer.Get", &GetArgs{}, &reply) || reply.Value != "first" {
		t.Fatalf("first call: %+v", reply)
	}

	ln.Close()
	ln.closeConns() // the server crashes
	if ck.Call(0, "KVServer.Get", &GetArgs{}, &GetReply{}) {
		t.Fatal("call to a dead server succeeded")
	}

	serveFakeKV(t, addr, &fakeKV{value: "second"})
	waitFor(t, 5*time.Second, "clerk to reach the restarted server", func() bool {
		reply = GetReply{}
		return ck.Call(0, "KVServer.Get", &GetArgs{}, &reply) && reply.Value == "second"
	})
}

// An error returned by the handler says nothing about the connection: the
// Clerk keeps it rather than redialling on every such reply.
func TestClerkKeepsConnectionOnHandlerError(t *testing.T) {
	ln := serveFakeKV(t, "127.0.0.1:0", &fakeKV{fail: true})
	ck := singleNodeClerk(ln.Addr().String())
	if ck.Call(0, "KVServer.Get", &GetArgs{}, &GetReply{}) {
		t.Fatal("call with a handler error reported success")
	}
	first := ck.servers[0]
	if first == nil {
		t.Fatal("connection dropped after a handler error")
	}
	ck.Call(0, "KVServer.Get", &GetArgs{}, &GetReply{})
	if ck.servers[0] != first {
		t.Fatal("handler error caused a redial")
	}
}

// trackingListener remembers accepted connections so a kill can close them.
type trackingListener struct {
	net.Listener
	mu     sync.Mutex
	conns  []net.Conn
	closed bool
}

func (l *trackingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		conn.Close()
	} else {
		l.conns = append(l.conns, conn)
	}
	return conn, nil
}

func (l *trackingListener) closeConns() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
	for _, conn := range l.conns {
		conn.Close()
	}
	l.conns = nil
}

// A server that accepts the connection but never answers must not hold the
// Clerk: the call gives up after clerkCallTimeout and the connection is dropped.
func TestClerkCallTimesOutOnHungServer(t *testing.T) {
	ck := singleNodeClerk(silentListener(t))
	done := make(chan bool, 1)
	go func() { done <- ck.Call(0, "KVServer.Get", &GetArgs{}, &GetReply{}) }()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("call to a hung server succeeded")
		}
	case <-time.After(clerkCallTimeout + 2*time.Second):
		t.Fatal("Clerk.Call blocked on a hung server")
	}
	if ck.servers[0] != nil {
		t.Fatal("connection to the hung server was kept")
	}
}

// The Clerk waits out the initial election (ErrInitElection) and retries the
// same server; ErrNoKey reads as an empty value.
func TestClerkHandlesElectionAndMissingKey(t *testing.T) {
	f := &fakeKV{value: "v", replies: []Err{ErrInitElection, ErrNoKey, ErrInitElection}}
	ck := singleNodeClerk(serveFakeKV(t, "127.0.0.1:0", f).Addr().String())
	if got := ck.Get("k"); got != "" { // ErrInitElection, then ErrNoKey
		t.Fatalf("Get = %q, want \"\" for a missing key", got)
	}
	ck.Put("k", "v") // ErrInitElection, then OK
	if f.puts != 1 {
		t.Fatalf("%d puts applied, want 1", f.puts)
	}
	if got := ck.Get("k"); got != "v" {
		t.Fatalf("Get = %q, want \"v\"", got)
	}
}

// A server id outside the configuration cannot be called.
func TestClerkCallUnknownServer(t *testing.T) {
	ck := singleNodeClerk("127.0.0.1:1")
	if ck.Call(3, "KVServer.Get", &GetArgs{}, &GetReply{}) {
		t.Fatal("call to a server outside the config succeeded")
	}
}

// Nothing listens: the dial fails and nothing is cached.
func TestClerkCallDialFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	ck := singleNodeClerk(addr)
	if ck.Call(0, "KVServer.Get", &GetArgs{}, &GetReply{}) || len(ck.servers) != 0 {
		t.Fatal("call to a closed port succeeded or cached a connection")
	}
}
