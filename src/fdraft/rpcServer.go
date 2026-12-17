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
	// Attempts per Call or CallContext before reporting the peer unreachable.
	// CallOnceContext does not use it.
	maxCallAttempts = 5
	// Backoff before retry n is (n + baseRetrySleep) ms.
	baseRetrySleep = 5
	// Upper bound on establishing a TCP connection to a peer, so an
	// unreachable host fails fast instead of waiting for the OS connect timeout.
	dialTimeout = 1 * time.Second
	// A failed dial is shared with callers that queued behind it for this long,
	// so they fail immediately instead of each dialling a dead peer in turn.
	// Kept below the retry backoff so a Call's own retries still redial, and
	// below the Raft senders' retry delays so theirs do too.
	dialBackoff = 5 * time.Millisecond
	// A single write to a peer that makes no progress for this long fails and
	// breaks the connection. Without it, a blackholed peer fills the TCP send
	// buffer and the write blocks until TCP keepalive gives up (minutes), with
	// every other call to that peer queued behind it. Long enough for a large
	// snapshot over a slow WAN link; below SNAPSHOT_TIMEOUT_DURATION.
	writeTimeout = 5 * time.Second
	// A connection on which this many calls in a row time out without any
	// success in between is dropped and redialled: a hung peer whose kernel
	// still accepts data never breaks it otherwise, and every abandoned call
	// stays pending on it. A late reply to an abandoned call is discarded
	// anyway, so dropping loses nothing; one success resets the count.
	maxConsecutiveTimeouts = 3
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

	// Accepted connections, so Kill can close them as a crash would.
	connsMu deadlock.Mutex
	conns   map[net.Conn]struct{}
	killed  bool // set by Kill; later connections are closed at once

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
	fmt.Println(id, " listening on: ", me.Address, " durable writes (fsync):", syncWrites)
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
		if !s.trackConn(conn) {
			conn.Close() // accepted just as Kill ran
			continue
		}
		go func() {
			s.rpc.ServeConn(conn) // closes conn when it returns
			s.untrackConn(conn)
		}()
	}
}

func (s *Server) trackConn(conn net.Conn) bool {
	s.connsMu.Lock()
	defer s.connsMu.Unlock()
	if s.killed {
		return false
	}
	if s.conns == nil {
		s.conns = make(map[net.Conn]struct{})
	}
	s.conns[conn] = struct{}{}
	return true
}

func (s *Server) untrackConn(conn net.Conn) {
	s.connsMu.Lock()
	delete(s.conns, conn)
	s.connsMu.Unlock()
}

// Kill stops the node as a crash would: it stops Raft and the KV server, stops
// accepting, and closes every connection, incoming and outgoing. Peers see
// their connections break, drop them and redial, so once a node is restarted
// on the same address they reach the new process, not the dead one.
func (s *Server) Kill() {
	s.Proxy.kvServer.Kill()
	s.listener.Close()

	s.connsMu.Lock()
	s.killed = true
	conns := s.conns
	s.conns = nil
	s.connsMu.Unlock()
	for conn := range conns {
		conn.Close()
	}
	s.setPeers(nil) // outgoing connections; later Calls fail at once
	fmt.Println(s.id, " received kill")
}

/*
* Outgoing RPCs
 */

// Call is CallContext without a deadline.
func (s *Server) Call(id int, method string, args, reply any) bool {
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
func (s *Server) CallContext(ctx context.Context, id int, method string, args, reply any) bool {
	return s.call(ctx, id, method, args, reply, false)
}

// CallOnceContext is CallContext for callers that run their own retry loop, so
// the two layers' retries do not multiply. A failed dial is reported at once.
// Only a failure on an already open connection is retried, once and without
// backoff: it may just be stale because the peer restarted.
func (s *Server) CallOnceContext(ctx context.Context, id int, method string, args, reply any) bool {
	return s.call(ctx, id, method, args, reply, true)
}

// call implements CallContext and, if once is set, CallOnceContext.
func (s *Server) call(ctx context.Context, id int, method string, args, reply any, once bool) bool {
	p := (*s.peers.Load())[id]
	if p == nil {
		return false // not a peer in the current configuration
	}
	for attempt := 1; ; attempt++ {
		if ctx.Err() != nil {
			return false
		}
		client, reused, err := p.get()
		if err == nil {
			err = callWithContext(ctx, client, method, args, reply)
			if err == nil {
				p.timeouts.Store(0)
				return true
			}
			if _, ok := err.(rpc.ServerError); ok {
				p.timeouts.Store(0) // the peer answered
				return false
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				// We stopped waiting. Once may be a slow peer; many in a row
				// with no answer means a hung one.
				p.noteTimeout(client)
				return false
			}
			// A transport failure (e.g. a write that hit writeTimeout): the
			// connection is broken even if ctx has also expired by now.
			p.drop(client)
			if ctx.Err() != nil {
				return false
			}
		} else if errors.Is(err, errPeerRemoved) {
			return false // removed mid-call; retrying cannot succeed
		}
		if once {
			if !reused || attempt > 1 {
				return false
			}
			continue // the open connection was stale: redial now
		}
		if attempt == maxCallAttempts {
			return false
		}
		if !sleepContext(ctx, time.Duration(attempt+baseRetrySleep)*time.Millisecond) {
			return false
		}
	}
}

// callWithContext is client.Call that stops waiting when ctx is done. It
// returns ctx.Err() only when it gave up waiting; any other error comes from
// the call itself. client.Go writes the request before returning, so a write
// that cannot progress is bounded by writeTimeout, not by ctx.
func callWithContext(ctx context.Context, client *rpc.Client, method string, args, reply any) error {
	call := client.Go(method, args, reply, make(chan *rpc.Call, 1))
	// A call that already finished (e.g. its write failed inside Go) reports
	// its own outcome, even if ctx expired meanwhile: a select with both cases
	// ready picks at random and could disguise a broken connection as a
	// timeout, keeping it cached.
	select {
	case <-call.Done:
		return call.Error
	default:
	}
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

	timeouts atomic.Int32 // calls timed out in a row; see maxConsecutiveTimeouts

	dialMu      deadlock.Mutex // one dial at a time; guards the fields below
	closed      bool           // removed from the configuration; never reconnect
	lastDialErr error
	lastDialAt  time.Time
}

func newPeerConn(addr string) *peerConn {
	return &peerConn{addr: addr, dial: dialTCP}
}

func dialTCP(addr string) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", addr, dialTimeout)
	if err != nil {
		return nil, err
	}
	return deadlineConn{Conn: conn, timeout: writeTimeout}, nil
}

// deadlineConn fails any single write that makes no progress for timeout.
// net/rpc then fails the call; bufio keeps failing later writes on the same
// client, so nothing is written onto a stream a partial request corrupted, and
// CallContext drops the connection and redials.
type deadlineConn struct {
	net.Conn
	timeout time.Duration
}

func (c deadlineConn) Write(b []byte) (int, error) {
	if err := c.Conn.SetWriteDeadline(time.Now().Add(c.timeout)); err != nil {
		return 0, err
	}
	return c.Conn.Write(b)
}

// get returns the shared connection, dialling one if there is none. Concurrent
// callers wait for a single dial and share its result. reused reports that the
// connection was already open rather than dialled by this call.
func (p *peerConn) get() (c *rpc.Client, reused bool, err error) {
	if c := p.client.Load(); c != nil {
		return c, true, nil
	}
	p.dialMu.Lock()
	defer p.dialMu.Unlock()
	if p.closed {
		return nil, false, errPeerRemoved
	}
	if c := p.client.Load(); c != nil {
		return c, true, nil // connected while we waited
	}
	if p.lastDialErr != nil && time.Since(p.lastDialAt) < dialBackoff {
		return nil, false, p.lastDialErr // a dial just failed; don't pile on
	}
	conn, err := p.dial(p.addr)
	p.lastDialAt, p.lastDialErr = time.Now(), err
	if err != nil {
		return nil, false, err
	}
	// Only dialMu holders install connections, after checking closed, so
	// nothing can have raced us here and close cannot be undone.
	c = rpc.NewClient(conn)
	p.client.Store(c)
	return c, false, nil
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

// noteTimeout counts a call on c that timed out, and drops c once
// maxConsecutiveTimeouts have done so with no answer in between.
func (p *peerConn) noteTimeout(c *rpc.Client) {
	if p.timeouts.Add(1) >= maxConsecutiveTimeouts {
		p.timeouts.Store(0)
		p.drop(c)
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

// alive is checked before and after every handler. After: Kill marks the node
// dead before it closes the persister, so if the handler's write was dropped
// by a concurrent Kill, alive already fails when the handler returns, and the
// reply (a vote, an ack, an OK to a client) is replaced by errKilled. Without
// it, a peer could act on state the node never wrote to disk.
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
	return proxy.alive()
}

func (proxy *Proxy) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	if err := proxy.alive(); err != nil {
		return err
	}
	proxy.kvServer.rf.AppendEntries(args, reply)
	return proxy.alive()
}

func (proxy *Proxy) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	if err := proxy.alive(); err != nil {
		return err
	}
	proxy.kvServer.rf.InstallSnapshot(args, reply)
	return proxy.alive()
}

// KV Server

func (proxy *Proxy) PutAppend(args *PutAppendArgs, reply *PutAppendReply) error {
	if err := proxy.alive(); err != nil {
		return err
	}
	proxy.kvServer.PutAppend(args, reply)
	return proxy.alive()
}

func (proxy *Proxy) Get(args *GetArgs, reply *GetReply) error {
	if err := proxy.alive(); err != nil {
		return err
	}
	proxy.kvServer.Get(args, reply)
	return proxy.alive()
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
