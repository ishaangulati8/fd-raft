package fdraft

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"sync/atomic"
	"time"

	"github.com/sasha-s/go-deadlock"
)

const (
	// maxraftstate handed to the KV server; Raft recommends ~1 MB.
	defaultMaxRaftState = 1000000
	// Attempts per Call before reporting the peer unreachable.
	maxCallAttempts = 5
	// Backoff before retry n is (n + baseRetrySleep) ms.
	baseRetrySleep = 5
	// Upper bound on establishing a TCP connection to a peer, so an
	// unreachable host fails fast instead of waiting for the OS connect timeout.
	dialTimeout = 1 * time.Second
	// A failed dial is shared with callers that queued behind it for this long,
	// so they fail immediately instead of each dialling a dead peer in turn.
	// Kept below the retry backoff so a Call's own retries still redial.
	dialBackoff = 5 * time.Millisecond
)

var (
	errKilled      = errors.New("Killed")
	errPeerRemoved = errors.New("peer removed from configuration")
)

// Server hosts one node: it serves the Raft and KVServer RPCs through its Proxy
// and keeps one reusable connection per peer for outgoing Raft RPCs.
type Server struct {
	id       int
	listener net.Listener
	rpc      *rpc.Server

	// Peers by node id, excluding this node. Copy-on-write: the map is never
	// modified after it is published, so Call reads it without locking and
	// setPeers swaps in a new one.
	peers   atomic.Pointer[map[int]*peerConn]
	peersMu deadlock.Mutex // serialises setPeers; readers never take it

	Proxy *Proxy
}

// Proxy is the RPC receiver. It exposes only the RPC entry points instead of
// every exported method of Raft and KVServer.
type Proxy struct {
	kvServer *KVServer
}

// MakeServer loads the cluster config for nodeCount nodes, starts node id and
// serves RPCs on the port from its configured address. wg.Done is called when
// the server stops serving.
func MakeServer(id, batching, nodeCount int, wg *deadlock.WaitGroup) *Server {
	config := BuildConfig(nodeCount)
	me, err := config.GetAtIndex(id)
	if err != nil {
		panic(err)
	}
	addr, err := listenAddr(me.Address)
	if err != nil {
		panic(err)
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		panic(err)
	}
	s := newServer(id, batching, config, MakePersister(id), ln, defaultMaxRaftState)
	fmt.Println(id, " listening on: ", me.Address)
	go func() {
		defer wg.Done()
		s.serve()
	}()
	return s
}

// newServer starts the KV server and Raft for node id and registers the RPC
// handlers. It does not accept connections until serve is called.
func newServer(id, batching int, config Config, persister *Persister, ln net.Listener, maxraftstate int) *Server {
	s := &Server{
		id:       id,
		listener: ln,
		Proxy:    &Proxy{},
	}
	s.setPeers(config.Nodes)
	s.Proxy.kvServer = StartKVServer(config.Nodes, id, persister, s, maxraftstate, batching)
	s.rpc = rpc.NewServer()
	s.rpc.RegisterName("Raft", s.Proxy)
	s.rpc.RegisterName("KVServer", s.Proxy)
	return s
}

// listenAddr turns a node's advertised address into the address to bind:
// all interfaces on the same port. Cloud nodes advertise public IPs that are
// not necessarily bound locally.
func listenAddr(advertised string) (string, error) {
	_, port, err := net.SplitHostPort(advertised)
	if err != nil {
		return "", fmt.Errorf("invalid node address %q: %w", advertised, err)
	}
	return net.JoinHostPort("", port), nil
}

// serve accepts connections until the listener is closed by Kill.
func (s *Server) serve() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) { // closed by Kill
				fmt.Println(s.id, " exiting now")
				return
			}
			panic(err)
		}
		go s.rpc.ServeConn(conn)
	}
}

// Kill stops the node and its listener. Connections that are already open stay
// up, but every RPC on them now fails with errKilled.
func (s *Server) Kill() {
	s.Proxy.kvServer.Kill()
	s.listener.Close()
	fmt.Println(s.id, " received kill")
}

/*
* Outgoing RPCs
 */

// Call is CallContext without a deadline.
func (s *Server) Call(id int, method string, args, reply interface{}) bool {
	return s.CallContext(context.Background(), id, method, args, reply)
}

// CallContext invokes method on peer id and reports whether it completed.
// Transport failures drop the connection and are retried with a short backoff,
// up to maxCallAttempts. An error returned by the peer itself (e.g. errKilled)
// is not retried: the connection is healthy and the answer would not change.
//
// Once ctx is done, CallContext stops retrying and returns false, so an attempt
// the caller has given up on does not keep running in the background. A
// request already on the wire cannot be recalled: its response may still be
// decoded into reply later, so callers must not reuse reply after a cancel.
func (s *Server) CallContext(ctx context.Context, id int, method string, args, reply interface{}) bool {
	p := (*s.peers.Load())[id]
	if p == nil {
		return false // not a peer in the current configuration
	}
	for attempt := 1; ; attempt++ {
		if ctx.Err() != nil {
			return false
		}
		client, err := p.get()
		if err == nil {
			err = callWithContext(ctx, client, method, args, reply)
			if err == nil {
				return true
			}
			if ctx.Err() != nil {
				return false // gave up; the connection is slow, not broken
			}
			if _, ok := err.(rpc.ServerError); ok {
				return false
			}
			p.drop(client)
		} else if errors.Is(err, errPeerRemoved) {
			return false // removed mid-call; retrying cannot succeed
		}
		if attempt == maxCallAttempts {
			return false
		}
		if !sleepContext(ctx, time.Duration(attempt+baseRetrySleep)*time.Millisecond) {
			return false
		}
	}
}

// callWithContext is client.Call that stops waiting when ctx is done.
func callWithContext(ctx context.Context, client *rpc.Client, method string, args, reply interface{}) error {
	call := client.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-call.Done:
		return call.Error
	case <-ctx.Done():
		return ctx.Err()
	}
}

// sleepContext sleeps for d, returning false early if ctx is done first.
func sleepContext(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// setPeers makes nodes the current peer set. Peers whose id and address are
// unchanged keep their connection; removed or re-addressed peers are closed,
// and calls still holding them fail with errPeerRemoved instead of redialling.
// It is called at startup and is the hook for dynamic reconfiguration.
func (s *Server) setPeers(nodes []Node) {
	s.peersMu.Lock()
	var old map[int]*peerConn
	if m := s.peers.Load(); m != nil {
		old = *m
	}
	next := make(map[int]*peerConn, len(nodes))
	for _, node := range nodes {
		if node.Id == s.id {
			continue
		}
		if p := old[node.Id]; p != nil && p.addr == node.Address {
			next[node.Id] = p
		} else {
			next[node.Id] = newPeerConn(node.Address)
		}
	}
	s.peers.Store(&next)
	s.peersMu.Unlock()

	// Close outside peersMu: close may wait for an in-progress dial.
	for id, p := range old {
		if next[id] != p {
			p.close()
		}
	}
}

// peerConn is a lazily dialled connection to one peer, shared by all callers:
// net/rpc multiplexes concurrent calls over a single client.
type peerConn struct {
	addr   string
	client atomic.Pointer[rpc.Client] // nil until connected; read without locks
	dial   func(addr string) (net.Conn, error)

	dialMu      deadlock.Mutex // one dial at a time; guards the fields below
	closed      bool           // removed from the configuration; never reconnect
	lastDialErr error
	lastDialAt  time.Time
}

func newPeerConn(addr string) *peerConn {
	return &peerConn{addr: addr, dial: dialTCP}
}

func dialTCP(addr string) (net.Conn, error) {
	return net.DialTimeout("tcp", addr, dialTimeout)
}

// get returns the shared connection, dialling one if there is none. Concurrent
// callers wait for a single dial and share its result.
func (p *peerConn) get() (*rpc.Client, error) {
	if c := p.client.Load(); c != nil {
		return c, nil
	}
	p.dialMu.Lock()
	defer p.dialMu.Unlock()
	if p.closed {
		return nil, errPeerRemoved
	}
	if c := p.client.Load(); c != nil {
		return c, nil // connected while we waited
	}
	if p.lastDialErr != nil && time.Since(p.lastDialAt) < dialBackoff {
		return nil, p.lastDialErr // a dial just failed; don't pile on
	}
	conn, err := p.dial(p.addr)
	p.lastDialAt, p.lastDialErr = time.Now(), err
	if err != nil {
		return nil, err
	}
	// Only dialMu holders install connections, after checking closed, so
	// nothing can have raced us here and close cannot be undone.
	c := rpc.NewClient(conn)
	p.client.Store(c)
	return c, nil
}

// close permanently retires the peer and closes its connection.
func (p *peerConn) close() {
	p.dialMu.Lock()
	p.closed = true
	c := p.client.Swap(nil)
	p.dialMu.Unlock()
	if c != nil {
		c.Close()
	}
}

// drop closes a failed connection, unless it was already replaced by a newer one.
func (p *peerConn) drop(c *rpc.Client) {
	if p.client.CompareAndSwap(c, nil) {
		c.Close()
	}
}

/*
* Exported RPC handlers
 */

func (proxy *Proxy) alive() error {
	if proxy.kvServer.killed() {
		return errKilled
	}
	return nil
}

// Raft

func (proxy *Proxy) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	if err := proxy.alive(); err != nil {
		return err
	}
	proxy.kvServer.rf.RequestVote(args, reply)
	return nil
}

func (proxy *Proxy) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	if err := proxy.alive(); err != nil {
		return err
	}
	proxy.kvServer.rf.AppendEntries(args, reply)
	return nil
}

func (proxy *Proxy) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	if err := proxy.alive(); err != nil {
		return err
	}
	proxy.kvServer.rf.InstallSnapshot(args, reply)
	return nil
}

// KV Server

func (proxy *Proxy) PutAppend(args *PutAppendArgs, reply *PutAppendReply) error {
	if err := proxy.alive(); err != nil {
		return err
	}
	proxy.kvServer.PutAppend(args, reply)
	return nil
}

func (proxy *Proxy) Get(args *GetArgs, reply *GetReply) error {
	if err := proxy.alive(); err != nil {
		return err
	}
	proxy.kvServer.Get(args, reply)
	return nil
}

/*
* Local helpers for tests and debugging (not RPC-callable: wrong signature)
 */

func (proxy *Proxy) GetLeaderId() int {
	rf := proxy.kvServer.rf
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.LeaderId
}

func (proxy *Proxy) PrintRfLogs() {
	rf := proxy.kvServer.rf
	rf.mu.Lock()
	defer rf.mu.Unlock()
	fmt.Println(rf.Logs)
	fmt.Println()
}

func (proxy *Proxy) GetCommitQuorum() []int {
	return proxy.kvServer.rf.GetCommitQuorum()
}
