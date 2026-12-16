package fdraft

import (
	"errors"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"
)

type linkState int

const (
	linkUp      linkState = iota
	linkSilent            // packets vanish: calls hang, dials time out
	linkRefused           // open connections are reset and dials fail at once
)

type link struct{ from, to int }

// faultNet injects faults into the connections between nodes; clients are not
// affected. Faults are per direction of travel: on a connection that a dialled
// to b, requests travel a->b and replies b->a.
type faultNet struct {
	mu    sync.Mutex
	state map[link]linkState
	conns map[*faultConn]struct{}
}

func newFaultNet() *faultNet {
	return &faultNet{state: map[link]linkState{}, conns: map[*faultConn]struct{}{}}
}

// install routes s's outgoing peer connections through n. A node sends nothing
// in its first 15s, so this runs before its first dial.
func (n *faultNet) install(s *Server) {
	for id, p := range *s.peers.Load() {
		p.dialMu.Lock()
		p.dial = func(addr string) (net.Conn, error) { return n.dial(s.id, id, addr) }
		p.dialMu.Unlock()
	}
}

// linkLocked is the state of a TCP exchange between a and b, which needs both directions.
func (n *faultNet) linkLocked(a, b int) linkState {
	return max(n.state[link{a, b}], n.state[link{b, a}])
}

func (n *faultNet) dial(from, to int, addr string) (net.Conn, error) {
	deadline := time.Now().Add(dialTimeout)
	for {
		n.mu.Lock()
		st := n.linkLocked(from, to)
		n.mu.Unlock()
		if st == linkRefused {
			return nil, syscall.ECONNREFUSED
		}
		if st == linkUp {
			break
		}
		if time.Now().After(deadline) {
			return nil, errors.New("dial timeout (injected)")
		}
		time.Sleep(10 * time.Millisecond)
	}
	conn, err := dialTCP(addr)
	if err != nil {
		return nil, err
	}
	c := &faultConn{Conn: conn, n: n, from: from, to: to, closed: make(chan struct{})}
	n.mu.Lock()
	n.conns[c] = struct{}{}
	n.mu.Unlock()
	return c, nil
}

// set changes the given directions at once. Connections that can no longer
// carry a valid stream (refused, or bytes already lost on a link that is now
// healed) are reset.
func (n *faultNet) set(st linkState, links ...link) {
	n.mu.Lock()
	for _, l := range links {
		n.state[l] = st
	}
	var reset []*faultConn
	for c := range n.conns {
		now := n.linkLocked(c.from, c.to)
		if now == linkRefused || (c.lossy && now == linkUp) {
			reset = append(reset, c)
		}
	}
	n.mu.Unlock()
	for _, c := range reset {
		c.Close()
	}
}

// partition lets nodes talk only within their own group. Nodes in no group are
// isolated. Earlier faults are replaced in the same step, with no healed gap.
func (n *faultNet) partition(size int, groups ...[]int) {
	group := map[int]int{}
	for g, ids := range groups {
		for _, id := range ids {
			group[id] = g + 1
		}
	}
	n.mu.Lock()
	for a := range size {
		for b := range size {
			n.state[link{a, b}] = linkSilent
			if a == b || (group[a] != 0 && group[a] == group[b]) {
				n.state[link{a, b}] = linkUp
			}
		}
	}
	n.mu.Unlock()
	n.set(linkUp) // reset lossy connections on links that are up again
}

func (n *faultNet) heal(size int) {
	all := make([]int, size)
	for i := range all {
		all[i] = i
	}
	n.partition(size, all)
}

// reset breaks every open connection to or from id, once.
func (n *faultNet) reset(id int) int {
	n.mu.Lock()
	var reset []*faultConn
	for c := range n.conns {
		if c.from == id || c.to == id {
			reset = append(reset, c)
		}
	}
	n.mu.Unlock()
	for _, c := range reset {
		c.Close()
	}
	return len(reset)
}

// linksOf returns both directions between id and each other node.
func linksOf(id int, others ...int) []link {
	var ls []link
	for _, o := range others {
		if o != id {
			ls = append(ls, link{id, o}, link{o, id})
		}
	}
	return ls
}

type faultConn struct {
	net.Conn
	n         *faultNet
	from, to  int
	lossy     bool // bytes were lost, so the stream is unusable; guarded by n.mu
	closeOnce sync.Once
	closed    chan struct{}
}

// lost reports whether bytes travelling on l vanish, and remembers it.
func (c *faultConn) lost(l link) bool {
	c.n.mu.Lock()
	defer c.n.mu.Unlock()
	if c.n.state[l] != linkUp {
		c.lossy = true
	}
	return c.lossy
}

func (c *faultConn) Write(b []byte) (int, error) {
	select {
	case <-c.closed:
		return 0, net.ErrClosed
	default:
	}
	if c.lost(link{c.from, c.to}) {
		return len(b), nil // like a kernel buffering for a peer that is gone
	}
	return c.Conn.Write(b)
}

func (c *faultConn) Read(b []byte) (int, error) {
	k, err := c.Conn.Read(b)
	if err == nil && c.lost(link{c.to, c.from}) {
		<-c.closed // nothing arrives any more
		return 0, net.ErrClosed
	}
	return k, err
}

func (c *faultConn) Close() error {
	err := net.ErrClosed
	c.closeOnce.Do(func() {
		close(c.closed)
		err = c.Conn.Close()
		c.n.mu.Lock()
		delete(c.n.conns, c)
		c.n.mu.Unlock()
	})
	return err
}

// The fault layer itself must do what the cluster tests assume.
func TestFaultNet(t *testing.T) {
	target := newTestServer(t)
	go target.serve()
	defer target.Kill()
	caller := &Server{id: 1}
	caller.setPeers([]Node{{Id: 0, Address: target.listener.Addr().String()}})
	defer caller.setPeers(nil)
	n := newFaultNet()
	n.install(caller)
	vote := func(term int) bool {
		ok := make(chan bool, 1)
		go func() {
			ok <- caller.CallOnceContext(t.Context(), 0, "Raft.RequestVote", &RequestVoteArgs{Term: term, CandidateId: 1}, &RequestVoteReply{})
		}()
		select {
		case r := <-ok:
			return r
		case <-time.After(200 * time.Millisecond):
			return false
		}
	}
	term := func() int { tm, _ := target.Proxy.kvServer.rf.GetState(); return tm }

	if !vote(1) {
		t.Fatal("call failed on a healthy link")
	}
	n.set(linkRefused, link{1, 0})
	if vote(2) || term() != 1 {
		t.Fatal("call got through a refused link")
	}
	n.set(linkUp, link{1, 0})
	time.Sleep(2 * dialBackoff) // a failed dial is remembered this long
	if !vote(3) {
		t.Fatal("call failed after the refused link healed")
	}
	n.set(linkSilent, link{0, 1}) // replies only
	if vote(4) {
		t.Fatal("reply got through a silent link")
	}
	if term() != 4 {
		t.Fatal("request was lost although only replies are cut")
	}
	n.set(linkUp, link{0, 1})
	n.partition(2, []int{0}, []int{1})
	if vote(5) || term() != 4 {
		t.Fatal("call crossed a partition")
	}
	n.heal(2)
	waitFor(t, 3*time.Second, "call after healing", func() bool { return vote(6) })
	if n.reset(0) == 0 {
		t.Fatal("no connection to reset")
	}
	if !vote(7) {
		t.Fatal("call after a reset was not redialled")
	}
}
