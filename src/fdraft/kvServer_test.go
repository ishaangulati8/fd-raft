package fdraft

import (
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

// newTestKV returns a KVServer with no Raft attached and its applier running
// on the returned channel. Only the apply path is exercised.
func newTestKV(t *testing.T) (*KVServer, chan ApplyMsg) {
	t.Helper()
	kv := &KVServer{
		commandTbl: make(map[int]commandEntry),
		Tbl:        make(map[string]string),
		ClientTbl:  make(map[int64]applyResult),
	}
	applyCh := make(chan ApplyMsg)
	go kv.applier(applyCh, make(chan bool, 1), 0)
	return kv, applyCh
}

// applyOp delivers op and returns once the applier has finished processing it:
// the channel is unbuffered, so the trailing empty message is only received
// after the applier loops back around.
func applyOp(ch chan ApplyMsg, idx int, op Op) {
	ch <- ApplyMsg{CommandValid: true, Command: op, CommandIndex: idx, Type: CLIENT_OPERATION}
	ch <- ApplyMsg{}
}

func (kv *KVServer) get(key string) string {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.Tbl[key]
}

// register installs a pending reply channel as the RPC handler would.
func (kv *KVServer) register(idx int, op Op) chan applyResult {
	c := make(chan applyResult, 1)
	kv.mu.Lock()
	kv.commandTbl[idx] = commandEntry{op: op, replyCh: c}
	kv.mu.Unlock()
	return c
}

func recvResult(t *testing.T, c chan applyResult) applyResult {
	t.Helper()
	select {
	case r := <-c:
		return r
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for apply result")
		return applyResult{}
	}
}

func TestApplierPutAppendGet(t *testing.T) {
	kv, ch := newTestKV(t)
	defer close(ch)

	applyOp(ch, 1, Op{Type: opPut, Key: "k", Value: "a", ClientId: 1, OpId: 1})
	applyOp(ch, 2, Op{Type: opAppend, Key: "k", Value: "b", ClientId: 1, OpId: 2})
	applyOp(ch, 3, Op{Type: opAppend, Key: "new", Value: "x", ClientId: 1, OpId: 3})

	getOp := Op{Type: opGet, Key: "k", ClientId: 1, OpId: 4}
	c := kv.register(4, getOp)
	applyOp(ch, 4, getOp)
	if r := recvResult(t, c); r.Err != OK || r.Value != "ab" {
		t.Fatalf("Get k = %+v, want OK \"ab\"", r)
	}
	if got := kv.get("new"); got != "x" {
		t.Fatalf("append to missing key = %q, want \"x\"", got)
	}
}

func TestApplierDeduplicatesClientOps(t *testing.T) {
	kv, ch := newTestKV(t)
	defer close(ch)

	applyOp(ch, 1, Op{Type: opAppend, Key: "k", Value: "x", ClientId: 7, OpId: 1})
	// Same op re-submitted by the clerk after a timeout, now at a new log index.
	dup := Op{Type: opAppend, Key: "k", Value: "x", ClientId: 7, OpId: 1}
	c := kv.register(2, dup)
	applyOp(ch, 2, dup)
	if r := recvResult(t, c); r.Err != OK {
		t.Fatalf("duplicate reply = %+v, want OK", r)
	}
	if got := kv.get("k"); got != "x" {
		t.Fatalf("duplicate append applied twice: %q", got)
	}

	// A different client is not affected by client 7's history.
	applyOp(ch, 3, Op{Type: opAppend, Key: "k", Value: "y", ClientId: 8, OpId: 1})
	if got := kv.get("k"); got != "xy" {
		t.Fatalf("k = %q, want \"xy\"", got)
	}
}

func TestApplierReplacedEntryRepliesWrongLeader(t *testing.T) {
	kv, ch := newTestKV(t)
	defer close(ch)

	mine := Op{Type: opPut, Key: "k", Value: "mine", ClientId: 1, OpId: 1}
	c := kv.register(1, mine)
	// A new leader overwrote index 1 with a different command.
	applyOp(ch, 1, Op{Type: opPut, Key: "k", Value: "theirs", ClientId: 2, OpId: 1})
	if r := recvResult(t, c); r.Err != ErrWrongLeader {
		t.Fatalf("reply = %+v, want ErrWrongLeader", r)
	}
}

func TestApplierIgnoresNoOpEntries(t *testing.T) {
	kv, ch := newTestKV(t)
	defer close(ch)

	ch <- ApplyMsg{CommandValid: true, CommandIndex: 1, Type: NO_OP}
	ch <- ApplyMsg{}
	applyOp(ch, 2, Op{Type: opPut, Key: "k", Value: "v", ClientId: 1, OpId: 1})
	if got := kv.get("k"); got != "v" {
		t.Fatalf("k = %q after NO_OP + put", got)
	}
}

func TestApplierInstallsSnapshot(t *testing.T) {
	src := &KVServer{
		Tbl:       map[string]string{"a": "1"},
		ClientTbl: map[int64]applyResult{9: {OpId: 4}},
	}
	snap := src.kvServerSnapshot()

	kv, ch := newTestKV(t)
	defer close(ch)
	applyOp(ch, 1, Op{Type: opPut, Key: "old", Value: "x", ClientId: 1, OpId: 1})
	pending := kv.register(2, Op{Type: opGet, Key: "a", ClientId: 3, OpId: 1})

	ch <- ApplyMsg{SnapshotValid: true, Snapshot: snap, SnapshotIndex: 10}
	if r := recvResult(t, pending); r.Err != ErrWrongLeader {
		t.Fatalf("pending op after snapshot = %+v, want ErrWrongLeader", r)
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()
	if !reflect.DeepEqual(kv.Tbl, src.Tbl) || !reflect.DeepEqual(kv.ClientTbl, src.ClientTbl) {
		t.Fatalf("state after snapshot: tbl=%v clients=%v", kv.Tbl, kv.ClientTbl)
	}
	if kv.appliedCommandIndex != 10 || len(kv.commandTbl) != 0 {
		t.Fatalf("appliedCommandIndex=%d pending=%d", kv.appliedCommandIndex, len(kv.commandTbl))
	}
}

func TestApplierClosesPendingOnShutdown(t *testing.T) {
	kv := &KVServer{
		commandTbl: make(map[int]commandEntry),
		Tbl:        make(map[string]string),
		ClientTbl:  make(map[int64]applyResult),
	}
	ch := make(chan ApplyMsg)
	done := make(chan struct{})
	go func() { kv.applier(ch, make(chan bool, 1), 0); close(done) }()

	c := kv.register(5, Op{Type: opGet, Key: "k"})
	close(ch)
	<-done
	if _, ok := <-c; ok {
		t.Fatal("pending reply channel not closed on shutdown")
	}
}

func TestApplierTriggersSnapshoter(t *testing.T) {
	kv := &KVServer{
		commandTbl: make(map[int]commandEntry),
		Tbl:        make(map[string]string),
		ClientTbl:  make(map[int64]applyResult),
	}
	ch := make(chan ApplyMsg)
	trigger := make(chan bool, 1)
	go kv.applier(ch, trigger, 0)
	defer close(ch)

	applyOp(ch, snapshoterAppliedMsgInterval, Op{Type: opPut, Key: "a", ClientId: 1, OpId: 1})
	if len(trigger) != 0 {
		t.Fatal("triggered snapshot too early")
	}
	applyOp(ch, snapshoterAppliedMsgInterval+1, Op{Type: opPut, Key: "a", ClientId: 1, OpId: 2})
	if len(trigger) != 1 {
		t.Fatal("snapshot not triggered after interval")
	}
}

func TestKVSnapshotRoundTrip(t *testing.T) {
	src := &KVServer{
		Tbl:       map[string]string{"x": "1", "y": "22"},
		ClientTbl: map[int64]applyResult{1: {Value: "v", OpId: 3}, 2: {OpId: 9}},
	}
	data := src.kvServerSnapshot()
	if data == nil {
		t.Fatal("kvServerSnapshot returned nil")
	}
	dst := &KVServer{Tbl: map[string]string{"stale": "z"}}
	dst.readSnapshot(data)
	if !reflect.DeepEqual(dst.Tbl, src.Tbl) || !reflect.DeepEqual(dst.ClientTbl, src.ClientTbl) {
		t.Fatalf("round trip mismatch: %v %v", dst.Tbl, dst.ClientTbl)
	}
}

// Carrying on with the old table would silently lose the writes in the snapshot.
func TestKVReadSnapshotRefusesBadData(t *testing.T) {
	good := (&KVServer{Tbl: map[string]string{"a": "1"}, ClientTbl: map[int64]applyResult{1: {OpId: 1}}}).kvServerSnapshot()
	for name, data := range map[string][]byte{"empty": nil, "not gob": []byte("not gob"), "cut short": good[:len(good)-1]} {
		kv := &KVServer{Tbl: map[string]string{}}
		mustPanic(t, name, func() { kv.readSnapshot(data) })
	}
}

func TestKVHandlersRejectWhenKilled(t *testing.T) {
	kv := &KVServer{dead: 1}
	gr := &GetReply{}
	kv.Get(&GetArgs{Key: "k"}, gr)
	pr := &PutAppendReply{}
	kv.PutAppend(&PutAppendArgs{Key: "k", Op: opPut}, pr)
	if gr.Err != ErrShutdown || pr.Err != ErrShutdown {
		t.Fatalf("killed server replied %q / %q, want ErrShutdown", gr.Err, pr.Err)
	}
}

func TestKVHandlersRejectOnFollower(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.CurrentTerm = 2
	kv := &KVServer{rf: rf, commandTbl: map[int]commandEntry{}}
	gr := &GetReply{}
	kv.Get(&GetArgs{Key: "k"}, gr)
	pr := &PutAppendReply{}
	kv.PutAppend(&PutAppendArgs{Key: "k", Op: opPut}, pr)
	if gr.Err != ErrWrongLeader || pr.Err != ErrWrongLeader {
		t.Fatalf("follower replied %q / %q, want ErrWrongLeader", gr.Err, pr.Err)
	}
}

func TestKVHandlersRejectDuringInitialElection(t *testing.T) {
	kv := &KVServer{rf: newTestRaft(t, 5, 0), commandTbl: map[int]commandEntry{}}
	gr := &GetReply{}
	kv.Get(&GetArgs{Key: "k"}, gr)
	if gr.Err != ErrInitElection {
		t.Fatalf("term-0 reply %q, want ErrInitElection", gr.Err)
	}
}

func TestKVGetOnLeaderWaitsForApply(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.role, rf.CurrentTerm, rf.batching = Leader, 1, 1
	kv := &KVServer{rf: rf, commandTbl: map[int]commandEntry{}, Tbl: map[string]string{"k": "v"}, ClientTbl: map[int64]applyResult{}}

	applyCh := make(chan ApplyMsg)
	go kv.applier(applyCh, make(chan bool, 1), 0)
	defer close(applyCh)

	done := make(chan GetReply, 1)
	go func() {
		r := GetReply{}
		kv.Get(&GetArgs{Key: "k", ClientId: 1, OpId: 1}, &r)
		done <- r
	}()

	waitFor(t, 2*time.Second, "entry in leader log", func() bool {
		rf.mu.Lock()
		defer rf.mu.Unlock()
		return len(rf.Logs) == 1
	})
	rf.mu.Lock()
	e := rf.Logs[0]
	rf.mu.Unlock()
	applyCh <- ApplyMsg{CommandValid: true, Command: e.Command, CommandIndex: e.Index, Type: CLIENT_OPERATION}

	select {
	case r := <-done:
		if r.Err != OK || r.Value != "v" {
			t.Fatalf("Get reply %+v, want OK \"v\"", r)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Get did not return after apply")
	}
}

func TestKVGetFailsWhenTermChanges(t *testing.T) {
	rf := newTestRaft(t, 5, 0)
	rf.role, rf.CurrentTerm, rf.batching = Leader, 1, 1
	kv := &KVServer{rf: rf, commandTbl: map[int]commandEntry{}}

	done := make(chan GetReply, 1)
	go func() {
		r := GetReply{}
		kv.Get(&GetArgs{Key: "k", ClientId: 1, OpId: 1}, &r)
		done <- r
	}()
	time.Sleep(20 * time.Millisecond)
	rf.mu.Lock()
	rf.becomeFollower(2)
	rf.mu.Unlock()

	select {
	case r := <-done:
		if r.Err != ErrWrongLeader {
			t.Fatalf("reply %+v, want ErrWrongLeader", r)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Get did not give up after losing leadership")
	}
}

func TestOpAndResultString(t *testing.T) {
	cases := map[string]string{
		Op{Type: opGet, Key: "k"}.String():                   "{G k}",
		Op{Type: opPut, Key: "k", Value: "v"}.String():       "{P k:v}",
		Op{Type: opAppend, Key: "k", Value: "v"}.String():    "{A k:+v}",
		Op{Type: "?"}.String():                               "",
		applyResult{Err: OK, Value: "short"}.String():        "short",
		applyResult{Err: OK, Value: "0123456789AB"}.String(): "...23456789AB",
		applyResult{Err: ErrWrongLeader}.String():            ErrWrongLeader,
	}
	for got, want := range cases {
		if got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
}

func newTestLeaderKV(t *testing.T) (*KVServer, *Raft) {
	t.Helper()
	rf := newTestRaft(t, 5, 0)
	rf.role, rf.CurrentTerm, rf.batching = Leader, 1, 1
	kv := &KVServer{rf: rf, commandTbl: map[int]commandEntry{}, Tbl: map[string]string{}, ClientTbl: map[int64]applyResult{}}
	return kv, rf
}

func putAsync(kv *KVServer, args *PutAppendArgs) chan PutAppendReply {
	done := make(chan PutAppendReply, 1)
	go func() {
		r := PutAppendReply{}
		kv.PutAppend(args, &r)
		done <- r
	}()
	return done
}

func recvPut(t *testing.T, done chan PutAppendReply) PutAppendReply {
	t.Helper()
	select {
	case r := <-done:
		return r
	case <-time.After(2 * time.Second):
		t.Fatal("PutAppend did not return")
		return PutAppendReply{}
	}
}

func TestKVPutAppendRejectsDuringInitialElection(t *testing.T) {
	kv := &KVServer{rf: newTestRaft(t, 5, 0), commandTbl: map[int]commandEntry{}}
	r := PutAppendReply{}
	kv.PutAppend(&PutAppendArgs{Key: "k", Op: opPut}, &r)
	if r.Err != ErrInitElection {
		t.Fatalf("term-0 reply %q, want ErrInitElection", r.Err)
	}
}

func TestKVPutAppendOnLeaderWaitsForApply(t *testing.T) {
	kv, rf := newTestLeaderKV(t)
	applyCh := make(chan ApplyMsg)
	go kv.applier(applyCh, make(chan bool, 1), 0)
	defer close(applyCh)

	done := putAsync(kv, &PutAppendArgs{Key: "k", Value: "v", Op: opPut, ClientId: 1, OpId: 1})
	waitFor(t, 2*time.Second, "entry in leader log", func() bool {
		rf.mu.Lock()
		defer rf.mu.Unlock()
		return len(rf.Logs) == 1
	})
	rf.mu.Lock()
	e := rf.Logs[0]
	rf.mu.Unlock()
	applyCh <- ApplyMsg{CommandValid: true, Command: e.Command, CommandIndex: e.Index, Type: CLIENT_OPERATION}

	if r := recvPut(t, done); r.Err != OK {
		t.Fatalf("PutAppend reply %+v, want OK", r)
	}
	if got := kv.get("k"); got != "v" {
		t.Fatalf("k = %q after apply, want \"v\"", got)
	}
}

func TestKVPutAppendFailsWhenTermChanges(t *testing.T) {
	kv, rf := newTestLeaderKV(t)
	done := putAsync(kv, &PutAppendArgs{Key: "k", Op: opPut, ClientId: 1, OpId: 1})
	time.Sleep(20 * time.Millisecond)
	rf.mu.Lock()
	rf.becomeFollower(2)
	rf.mu.Unlock()
	if r := recvPut(t, done); r.Err != ErrWrongLeader {
		t.Fatalf("reply %+v, want ErrWrongLeader", r)
	}
}

// Shutdown while waiting: the applier closes the reply channel.
func TestKVPutAppendShutdownWhileWaiting(t *testing.T) {
	kv, rf := newTestLeaderKV(t)
	applyCh := make(chan ApplyMsg)
	go kv.applier(applyCh, make(chan bool, 1), 0)
	done := putAsync(kv, &PutAppendArgs{Key: "k", Op: opPut, ClientId: 1, OpId: 1})
	waitFor(t, 2*time.Second, "entry in leader log", func() bool {
		rf.mu.Lock()
		defer rf.mu.Unlock()
		return len(rf.Logs) == 1
	})
	close(applyCh) // applier exits and closes pending reply channels
	if r := recvPut(t, done); r.Err != ErrShutdown {
		t.Fatalf("reply %+v, want ErrShutdown", r)
	}
}

// Killed while waiting: both handlers give up with ErrShutdown.
func TestKVHandlersKilledWhileWaiting(t *testing.T) {
	kv, rf := newTestLeaderKV(t)
	done := putAsync(kv, &PutAppendArgs{Key: "k", Op: opPut, ClientId: 1, OpId: 1})
	gdone := make(chan GetReply, 1)
	go func() {
		r := GetReply{}
		kv.Get(&GetArgs{Key: "k", ClientId: 2, OpId: 1}, &r)
		gdone <- r
	}()
	waitFor(t, 2*time.Second, "entries in leader log", func() bool {
		rf.mu.Lock()
		defer rf.mu.Unlock()
		return len(rf.Logs) == 2
	})
	atomic.StoreInt32(&kv.dead, 1)
	if r := recvPut(t, done); r.Err != ErrShutdown {
		t.Fatalf("PutAppend reply %+v, want ErrShutdown", r)
	}
	select {
	case r := <-gdone:
		if r.Err != ErrShutdown {
			t.Fatalf("Get reply %+v, want ErrShutdown", r)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Get did not return after kill")
	}
}
