package fdraft

// TODO: change the call function for request vote, append entries and install snapshot.

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	labgob "encoding/gob"
	ewma "fd-raft/fdraft/ewma"
	lablog "fd-raft/fdraft/logger"

	"github.com/sasha-s/go-deadlock"
)

type ApplyMsg struct {
	CommandValid bool
	Command      any
	CommandIndex int
	Type         int

	// For 2D:
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

type Role int

const (
	LEADER_HEARTBEAT_TIME        time.Duration = 250
	ELECTION_TIMEOUT_BASE        time.Duration = 800 // TODO: Test with 300 the timer was running out too quickly.
	NULL_VALUE                   int           = -1
	RANDOM_RANGE                               = 400
	SNAPSHOT_CACHE_SIZE                        = 20
	QUORUM_CHECK_TIME            time.Duration = 4 * time.Second // Time interval to check the quorum performance.
	RPC_TIMEOUT_DURATION         time.Duration = 150 * time.Millisecond
	SNAPSHOT_TIMEOUT_DURATION    time.Duration = 7000 * time.Millisecond
	BATCHER_DURATION             time.Duration = 10
	RESPONSE_LATENCY_REQUIREMENT float64       = 50 * 1000000
	COMMIT_QUORUM_ONLY           int           = iota
	ALL_NODES
	ONLY_PEER
	COMMIT_QUORUM_SIZE int = 1 // Actual Commit Quorum Leader + commit quorum
	MAX_UNANSWERED_RPC int = 20
	CLIENT_OPERATION   int = iota
	NO_OP
)

// FAST_FAILURE_RETRY_DELAY is the wait before resending after an RPC failed
// outright rather than timing out. A crashed peer refuses connections
// instantly, so this alone sets how often it is redialled and how fast
// unansweredRPCCount reaches MAX_UNANSWERED_RPC. Declared on its own: a line
// added above would shift the iota values stored in persisted logs.
const FAST_FAILURE_RETRY_DELAY = 50 * time.Millisecond

const (
	Follower Role = iota
	Candidate
	Leader
)

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        deadlock.Mutex // Lock to protect shared access to this peer's state
	peers     []Node         // RPC end points of all peers
	persister *Persister     // Object to hold this peer's persisted state
	me        int            // this peer's index into peers[]
	dead      int32          // set by Kill()
	rpcServer *Server
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	CurrentTerm, LastKnownLeader                      int
	LeaderId, VotedFor, commitIndex, lastApplied      int
	electionTimeoutDuration                           time.Duration
	lastHeartBeatTime, electionTime, lastContact      time.Time
	nextIndex, matchIndex                             map[int]int
	Logs                                              []Log
	applyCh                                           chan ApplyMsg
	rand                                              *rand.Rand
	role                                              Role
	applyCond                                         *deadlock.Cond
	startIndex                                        int
	newEntry                                          bool
	reqSerialMap                                      map[int]int64
	LastIncludedIndex, LastIncludedTerm               int
	retry                                             bool
	snapshotSending                                   map[int]int // leader: peer -> term of the snapshot transfer running to it
	snapshot                                          []byte
	pendingSnapshot                                   bool
	skipSnapshot                                      bool
	snapShotCache                                     []Log
	pendingSnapshotLastTerm, pendingSnapshotLastIndex int
	ewmavgMap                                         map[int]EwmaEntry
	CommitQuorum                                      []int
	CommitQuorumIndex, CommitQuorumTerm               int // log position of the entry CommitQuorum came from; 0,0 = none (spec §4.1)
	pendingCommitQuorum                               []int
	pendingQuorumChange                               bool
	pendingQuorumChangeIndex                          int
	unansweredRPCCount                                map[int]int
	quorumChangeChan                                  chan bool // Channel to initiate commit quorum change when one of the followers hasn't responded for 20 continuos RPCs, only use non blocking send.
	zone                                              int
	batching                                          int
	persistSeq                                        uint64 // numbers persisted states in the order produced; see Persister.lastSeq
	lastEncodedState                                  []byte // encoding that persistSeq numbers; an unchanged state keeps its number
	fallbackIndex                                     int    // leader: highest index already broadcast by fallBackToMajority this term
	durableIndex                                      int    // leader: last log index known to be in its own stable storage; see checkCommit
}

type Log struct {
	Term          int
	Index         int
	Command       any
	Type          int
	Configuration NoOpEntry
}

// Message Definitions.
type RequestVoteArgs struct {
	// Your data here (2A, 2B).
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []Log
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
	XTerm   int
	XIndex  int
	XLen    int
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
	// The leader's active commit quorum and the log position it was announced
	// at (spec §6.3). The follower adopts it only if this position is fresher
	// than its own (Rule C8/S4): the no-op that announced it may have been
	// compacted out of the log the snapshot replaces.
	CommitQuorum      []int
	CommitQuorumIndex int
	CommitQuorumTerm  int
}

type InstallSnapshotReply struct {
	Term    int
	Success bool
}

type EwmaEntry struct {
	id  int
	avg *ewma.EWMA
}

type NoOpEntry struct {
	LeaderId     int
	CommitQuorum []int
}

func (ewmaEntry EwmaEntry) addValue(value float64) {
	ewmaEntry.avg.AddValue(value)
}

func (ewmaEntry EwmaEntry) getAvg() float64 {
	return ewmaEntry.avg.GetEWMA()
}

func (ewmaEntry EwmaEntry) String() string {
	return fmt.Sprintf("Id: %d, EWMA: %f", ewmaEntry.id, ewmaEntry.getAvg())
}

type EwmaHeap []EwmaEntry

func (h EwmaHeap) Len() int           { return len(h) }
func (h EwmaHeap) Less(i, j int) bool { return h[i].getAvg() < h[j].getAvg() }
func (h EwmaHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *EwmaHeap) Push(x EwmaEntry) {
	// Push and Pop use pointer receivers because they modify the slice's length,
	// not just its contents.
	*h = append(*h, x)
}

func (h *EwmaHeap) Pop() EwmaEntry {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[0 : n-1]
	return x
}

// return CurrentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {

	var term int
	var isleader bool
	// Your code here (2A).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	term = rf.CurrentTerm
	isleader = rf.role == Leader
	return term, isleader
}

func (rf *Raft) GetCommitQuorum() []int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	commitQuorum := make([]int, len(rf.CommitQuorum))
	copy(commitQuorum, rf.CommitQuorum)
	return commitQuorum
}

func (rf *Raft) encodedRaftState() []byte {
	buffer := new(bytes.Buffer)
	encoder := labgob.NewEncoder(buffer)
	encoder.Encode(rf.VotedFor)
	encoder.Encode(rf.CurrentTerm)
	encoder.Encode(rf.LastIncludedIndex)
	encoder.Encode(rf.LastIncludedTerm)
	encoder.Encode(rf.LastKnownLeader)
	encoder.Encode(rf.CommitQuorum)
	encoder.Encode(rf.CommitQuorumIndex)
	encoder.Encode(rf.CommitQuorumTerm)
	encoder.Encode(rf.Logs)
	return buffer.Bytes()
}

// nextPersistedState encodes the current persistent state and numbers it.
// Call with rf.mu held. A changed state gets the next number; an unchanged one
// keeps its number, so the Persister writes it once and later calls only wait
// for that write instead of rewriting it (most heartbeats and rejected votes
// change nothing). Numbering here, under rf.mu, is also what lets the
// Persister drop a write that reaches the disk after a newer one.
func (rf *Raft) nextPersistedState() (uint64, []byte) {
	data := rf.encodedRaftState()
	if rf.persistSeq == 0 || !bytes.Equal(data, rf.lastEncodedState) {
		rf.persistSeq++
		rf.lastEncodedState = data
	}
	return rf.persistSeq, data
}

// persist writes Raft's persistent state to stable storage before returning,
// while rf.mu is still held, so nothing can act on the new state before it is
// written. It records how far the log is saved in durableIndex, which is what
// lets checkCommit count the leader as a replica.
func (rf *Raft) persist() {
	seq, data := rf.nextPersistedState()
	rf.persister.SaveRaftState(seq, data)
	// A killed peer's write may have been dropped. Kill sets dead before it
	// closes the persister, so checking after the write catches every case.
	if !rf.killed() {
		rf.durableIndex, _ = rf.getLastLogIndexAndTerm()
	}
}

// persistAndUnlock encodes the state under rf.mu, releases rf.mu, then writes.
// RPC handlers defer it in place of rf.mu.Unlock: net/rpc sends the reply
// only after the handler returns, and deferred calls run before that, so the
// reply still waits for the write, but other goroutines no longer wait on
// rf.mu while the disk does.
func (rf *Raft) persistAndUnlock() {
	seq, data := rf.nextPersistedState()
	rf.mu.Unlock()
	rf.persister.SaveRaftState(seq, data)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	buffer := bytes.NewBuffer(data)
	decoder := labgob.NewDecoder(buffer)
	var CurrentTerm, VotedFor, LastIncludedIndex, LastIncludedTerm, LastKnownLeader int
	var CommitQuourm []int
	var CommitQuorumIndex, CommitQuorumTerm int
	var Logs []Log
	if decoder.Decode(&VotedFor) != nil ||
		decoder.Decode(&CurrentTerm) != nil ||
		decoder.Decode(&LastIncludedIndex) != nil ||
		decoder.Decode(&LastIncludedTerm) != nil ||
		decoder.Decode(&LastKnownLeader) != nil ||
		decoder.Decode(&CommitQuourm) != nil ||
		decoder.Decode(&CommitQuorumIndex) != nil ||
		decoder.Decode(&CommitQuorumTerm) != nil ||
		decoder.Decode(&Logs) != nil {
		panic("Decode Error")
	}
	rf.VotedFor = VotedFor
	rf.CurrentTerm = CurrentTerm
	// TODO: Add read from snapshot state here.
	rf.LastIncludedIndex = LastIncludedIndex
	rf.LastIncludedTerm = LastIncludedTerm
	rf.LastKnownLeader = LastKnownLeader
	rf.CommitQuorum = CommitQuourm
	rf.CommitQuorumIndex, rf.CommitQuorumTerm = CommitQuorumIndex, CommitQuorumTerm
	rf.Logs = Logs
	// lablog.Debug(rf.me, lablog.Persist, "Read Storage VotedFor: %d, CurrentTerm: %d, Logs: %v", rf.VotedFor, rf.CurrentTerm, rf.Logs)

}

// A service wants to switch to snapshot.  Only do so if Raft hasn't
// have more recent info since it communicate the snapshot on applyCh.
func (rf *Raft) CondInstallSnapshot(lastIncludedTerm int, lastIncludedIndex int, snapshot []byte) bool {

	return true
}

func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	// //fmt.Println(rf.me, "Taking snapshot for the index: ", index, "and temp log: ", rf.snapShotCache)
	defer rf.mu.Unlock()
	lastLogIndex, lastLogTerm := rf.getLastLogIndexAndTerm()
	lablog.Debug(rf.me, lablog.Snap, "Received Snapshot for index %d, my last included index %d, and current lastLogIndex %d and lastLogTerm %d and last applied %d", index, rf.LastIncludedIndex, lastLogIndex, lastLogTerm, rf.lastApplied)
	lastIndex, _ := rf.getLastLogIndexAndTerm()
	if index <= rf.LastIncludedIndex || index > lastIndex || index > rf.lastApplied {
		return
	}
	// remove the entries through the index(actual = index - 1), and keep the entries starting from index + 1(actual index = index)
	// copy them into a new slice
	// persist to the memory and return.
	lastIncludedIndex, lastIncludedTerm := rf.LastIncludedIndex, rf.LastIncludedTerm
	if index-1-rf.LastIncludedIndex >= 0 {
		lastIncludedIndex, lastIncludedTerm = rf.Logs[index-1-rf.LastIncludedIndex].Index, rf.Logs[index-1-rf.LastIncludedIndex].Term
	}
	// fill in raft cache
	// temp := make([]Log, 0)
	// rf.Logs = rf.Logs[index-rf.LastIncludedIndex:]
	// for i := index - rf.LastIncludedIndex; i < len(rf.Logs); i++ {
	// 	temp = append(temp, rf.Logs[i])
	// }
	// rf.Logs = make([]Log, len(temp))
	// copy(rf.Logs, temp)
	// rf.Logs = make([]Log, len(temp))
	// copy(rf.Logs, temp)
	cache := make([]Log, 0, SNAPSHOT_CACHE_SIZE)
	if index-rf.LastIncludedIndex < 20 {
		for i := 0; i < index-rf.LastIncludedIndex && i < len(rf.Logs); i++ {
			cache = append(cache, rf.Logs[i])
		}
	} else {
		cache = append(cache, rf.Logs[index-rf.LastIncludedIndex-20:index-rf.LastIncludedIndex]...)
	}
	rf.snapShotCache = cache
	rf.Logs = rf.Logs[index-rf.LastIncludedIndex:]
	rf.LastIncludedIndex, rf.LastIncludedTerm = lastIncludedIndex, lastIncludedTerm
	seq, raftState := rf.nextPersistedState()
	rf.persister.SaveStateAndSnapshot(seq, raftState, snapshot)
	// lastLogIndex, lastLogTerm = rf.getLastLogIndexAndTerm()
	lablog.Debug(rf.me, lablog.Snap, "Install snapshot successful for last included index %d", lastLogIndex)
	// lablog.Debug(rf.me, lablog.Snap, "Snapshot successful for index %d, my last included index %d and  my log is %v and current lastLogIndex %d and lastLogTerm and value at index 12 %v", index, rf.LastIncludedIndex, rf.Logs, lastLogIndex, lastLogTerm)
}

func (rf *Raft) Start(command any) (int, int, bool) {
	rf.mu.Lock()
	// defer
	// defer rf.mu.Unlock()
	index := -1
	term := rf.CurrentTerm
	isLeader := rf.role == Leader
	if isLeader {
		index, _ = rf.getLastLogIndexAndTerm()
		index += 1
		entry := Log{
			Term:    rf.CurrentTerm,
			Index:   index,
			Command: command,
			Type:    CLIENT_OPERATION,
		}

		rf.Logs = append(rf.Logs, entry)
		lablog.Debug(rf.me, lablog.HeartBeatLeader, "**********Starting agreement for index %d and term %d****************", index, term)
		rf.newEntry = true
		term := rf.CurrentTerm
		if rf.batching == 0 {
			rf.persist()
			rf.sendAppendEntries(term, COMMIT_QUORUM_ONLY)
		}
		rf.mu.Unlock()
		return index, term, isLeader
	}
	rf.mu.Unlock()
	return index, term, isLeader
}

func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	rf.persister.Close() // waits for an in-flight write; drops later ones
	rf.applyCond.Cond.Broadcast()
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

func Make(peers []Node, me int,
	persister *Persister, applyCh chan ApplyMsg, rpcServer *Server, batching int) *Raft {

	// TODO: Read from persistent storage.
	rf := &Raft{}
	rf.peers = peers
	rf.rpcServer = rpcServer
	rf.persister = persister
	rf.me = me
	rf.startIndex = 0
	rf.CurrentTerm = 0
	rf.VotedFor = -1
	rf.LeaderId = -1
	rf.LastKnownLeader = -1
	rf.role = Follower
	rf.retry = true
	rf.Logs = make([]Log, 0)
	rf.applyCh = applyCh
	rf.persister = persister
	rf.nextIndex = make(map[int]int, 0)
	rf.matchIndex = make(map[int]int, 0)
	rf.rand = rand.New(rand.NewSource(time.Now().UnixNano()))
	rf.lastHeartBeatTime = time.Now()
	rf.batching = batching
	rf.applyCond = new(deadlock.Cond)
	rf.applyCond.Cond = *sync.NewCond(&rf.mu)
	// sync.NewCond(&rf.mu)
	rf.resetElectionTimeout()

	// initialize from state persisted before a crash
	rf.LastIncludedIndex = 0
	rf.LastIncludedTerm = 0
	// TODO: Add snapshot read.
	rf.CommitQuorum = make([]int, 0)
	rf.readPersist(persister.ReadRaftState())
	rf.commitIndex = rf.LastIncludedIndex
	rf.lastApplied = rf.LastIncludedIndex
	// rf.ewmavg = ewma.NewEWMA(0)
	rf.pendingCommitQuorum = make([]int, 0)
	rf.pendingQuorumChange = false
	rf.pendingQuorumChangeIndex = NULL_VALUE
	rf.quorumChangeChan = make(chan bool) // only use non blocking send.
	rf.zone = rf.me                       // TODO: Read from config.

	// start ticker goroutine to start elections
	go rf.ticker()
	// go rf.heartBeatTicker()
	go rf.committer()

	//fmt.Println("Me", rf.me, " ,Commit Quourm: ", rf.CommitQuorum, " Last Leader: ", rf.LastKnownLeader)
	return rf
}

func (rf *Raft) batcher() {
	for !rf.killed() {
		rf.mu.Lock()
		if rf.role != Leader {
			rf.mu.Unlock()
			return
		}
		if rf.newEntry && rf.role == Leader {
			rf.newEntry = false
			term := rf.CurrentTerm
			rf.persist()
			// A heartbeat or retry may have replicated these entries already;
			// if so, this save was all their commit was waiting for.
			rf.checkCommit()
			rf.sendAppendEntries(term, COMMIT_QUORUM_ONLY)
			rf.mu.Unlock()
		} else {
			rf.mu.Unlock()
		}
		time.Sleep(BATCHER_DURATION * time.Millisecond)
	}
}

/*
**************************************************************************************************************************
       	    	 	 	 	 	 	 	 	Election Region
**************************************************************************************************************************
*/

func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	// ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	ok := rf.rpcServer.Call(server, "Raft.RequestVote", args, reply)
	return ok
}

func (rf *Raft) resetElectionTimeout() {
	rf.electionTimeoutDuration = time.Duration((ELECTION_TIMEOUT_BASE + time.Duration(rf.rand.Intn(RANDOM_RANGE))) * time.Millisecond)
	rf.electionTime = time.Now().Add(rf.electionTimeoutDuration)
	rf.lastContact = time.Now()
	lablog.Debug(rf.me, lablog.Timer, "Reset the election timer to %v", rf.electionTime)
}

// The ticker go routine starts a new election if this peer hasn't received
// heartsbeats recently.
func (rf *Raft) ticker() {
	// time.Sleep(5 * time.Second)
	time.Sleep(15 * time.Second)
	for !rf.killed() {
		var sleepTime time.Duration
		rf.mu.Lock()
		if rf.role == Leader {
			rf.resetElectionTimeout()
			sleepTime = rf.electionTimeoutDuration
		} else {
			if time.Now().After(rf.electionTime) {
				// run election
				////////fmt.Println("starting election ", rf.me)
				lablog.Debug(rf.me, lablog.VoteCandidate, "Changing to candidate and starting election")
				//fmt.Println(rf.me, " starting election")
				rf.startElection()
			} else {
				// sleep for some more time.
				sleepTime = time.Until(rf.electionTime)
			}
		}
		rf.mu.Unlock()
		time.Sleep(sleepTime)

	}
}

func (rf *Raft) startElection() {
	rf.CurrentTerm = rf.CurrentTerm + 1
	rf.role = Candidate
	rf.VotedFor = rf.me
	rf.persist()
	// Request vote request
	votesCount := 1
	votesReceived := make(map[int]struct{})
	votesReceived[rf.me] = struct{}{}
	////////fmt.Println("Initial vote count for me: ", rf.me, " is: ", voteCount)
	lastIndex, lastTerm := rf.getLastLogIndexAndTerm()
	requestVoteArgs := &RequestVoteArgs{
		Term:         rf.CurrentTerm,
		CandidateId:  rf.me,
		LastLogIndex: lastIndex,
		LastLogTerm:  lastTerm,
	}
	defer rf.resetElectionTimeout()
	// Debug()
	for index := range rf.peers {
		if index == rf.me {
			continue
		}
		go func(peer int, requestVoteArgs *RequestVoteArgs /*, votesCount *int*/) {
			rf.mu.Lock()
			if rf.role != Candidate || rf.CurrentTerm != requestVoteArgs.Term {
				rf.mu.Unlock()
				return
			}
			rf.mu.Unlock()
			requestVoteReply := new(RequestVoteReply)
			fmt.Println(rf.me, " sending request vote to the follower ", peer)
			ok := rf.sendRequestVote(peer, requestVoteArgs, requestVoteReply)
			if !ok {
				return
			}
			rf.mu.Lock()
			// defer rf.mu.Unlock()
			if rf.CurrentTerm != requestVoteArgs.Term {
				lablog.Debug(rf.me, lablog.StaleRpcResponse, "Got a stale response from server S-%d, with request term %d and my current term %d", peer, requestVoteArgs.Term, rf.CurrentTerm)
				rf.mu.Unlock()
				return
			}
			if rf.CurrentTerm < requestVoteReply.Term {
				////////fmt.Println("Me ", rf.me, " becoming follower start election")
				rf.becomeFollower(requestVoteReply.Term)
				rf.resetElectionTimeout()
				rf.persist()
				rf.mu.Unlock()
				return
			}
			// Stale RPC reply
			if rf.role != Candidate {
				rf.mu.Unlock()
				return
			}
			if requestVoteReply.VoteGranted {
				votesCount += 1
				votesReceived[peer] = struct{}{}
				// TODO: Make dynamic for flexible commit.
				if ((rf.LastKnownLeader == NULL_VALUE || COMMIT_QUORUM_SIZE+1 >= len(rf.peers)) && votesCount >= (len(rf.peers)/2)+1) ||
					(COMMIT_QUORUM_SIZE+1 < len(rf.peers) && (rf.commitQuorumVoteSatisfied(votesCount, votesReceived) || rf.pessimisticVoteQuorumSatisfied(votesCount))) {
					////////fmt.Println("Me changing to leader ", rf.me, "with votes", votesCount, "total nodes", len(rf.peers), "with term", rf.CurrentTerm)
					// convert to leader
					rf.becomeLeader()
					term := rf.CurrentTerm
					lablog.Debug(rf.me, lablog.Leader, "Won the election for the term %d and vote count %d", rf.CurrentTerm, votesCount)
					rf.sendAppendEntries(term, ALL_NODES)
					rf.mu.Unlock()
					return
				}
			}
			rf.mu.Unlock()

		}(index, requestVoteArgs /*, &voteCount*/)
	}

}

func (rf *Raft) commitQuorumVoteSatisfied(votesCount int, votesReceived map[int]struct{}) bool {
	var isCommitQuorumSatisfied = false
	for _, v := range rf.CommitQuorum {
		if _, ok := votesReceived[v]; ok {
			isCommitQuorumSatisfied = true
			break
		}
	}
	if _, ok := votesReceived[rf.LastKnownLeader]; ok {
		isCommitQuorumSatisfied = true
	}
	if isCommitQuorumSatisfied && votesCount > (len(rf.peers)/2)+1 {
		//fmt.Println(rf.me, " Candidate vote map: ", votesReceived)
		return true
	}
	return false
}

func (rf *Raft) pessimisticVoteQuorumSatisfied(votesCount int) bool {
	// if size of peers is 3 -> then no commit quorum is possible
	return votesCount > len(rf.peers)-COMMIT_QUORUM_SIZE
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (2A, 2B).
	fmt.Println("Got vote request from", rf.me, args.CandidateId)
	rf.mu.Lock()
	// Runs last: the vote is written outside rf.mu, before the reply is sent.
	defer rf.persistAndUnlock()

	reply.Term = rf.CurrentTerm
	reply.VoteGranted = false
	if args.Term < rf.CurrentTerm {
		lablog.Debug(rf.me, lablog.Vote, "Rejecting stale candidate %d with term %d, as current term %d", args.CandidateId, args.Term, rf.CurrentTerm)
		return
	}
	if rf.CurrentTerm < args.Term {
		////////fmt.Println("Me ", rf.me, " becoming follower Request vote")
		rf.becomeFollower(args.Term)
	}
	reply.Term = rf.CurrentTerm
	if rf.VotedFor == -1 || rf.VotedFor == args.CandidateId {
		// check if log is at least upto date
		if rf.isRPCLogUpToDate(args.LastLogIndex, args.LastLogTerm) {
			rf.VotedFor = args.CandidateId
			// reset election timer after granting vote. Figure 2 Rules for follower.
			reply.VoteGranted = true
			reply.Term = rf.CurrentTerm
			rf.resetElectionTimeout()

			lablog.Debug(rf.me, lablog.Vote, "Granting vote to candidate %d with term %d", args.CandidateId, args.Term)
			return
		}
	}
	lablog.Debug(rf.me, lablog.Vote, "Rejecting candidate %d with term %d, as current term %d", args.CandidateId, args.Term, rf.CurrentTerm)
}

/*
**************************************************************************************************************************
       	    	 	 	 	 	 	 	 	Leader Region
**************************************************************************************************************************
*/

func (rf *Raft) becomeLeader() {
	rf.role = Leader
	rf.LeaderId = rf.me
	rf.nextIndex = make(map[int]int)
	rf.matchIndex = make(map[int]int)
	rf.reqSerialMap = make(map[int]int64)
	rf.snapshotSending = make(map[int]int)
	rf.unansweredRPCCount = make(map[int]int)
	rf.snapShotCache = make([]Log, 0)
	rf.ewmavgMap = map[int]EwmaEntry{}
	rf.LastKnownLeader = rf.me
	rf.fallbackIndex = 0
	rf.durableIndex = 0 // a value from an earlier leadership may cover entries since replaced
	lastIndex, _ := rf.getLastLogIndexAndTerm()
	for index := range rf.peers {
		if index == rf.me {
			continue
		}
		rf.nextIndex[index] = lastIndex + 1
		rf.matchIndex[index] = 0
		rf.reqSerialMap[index] = 0
		rf.unansweredRPCCount[index] = 0
		rf.ewmavgMap[index] = EwmaEntry{
			id:  index,
			avg: ewma.NewEWMA(0.785),
		}
	}
	go rf.heartBeatTicker()
	if rf.batching == 1 {
		go rf.batcher() //TODO:  Use while doing performance testing.
	}
	// TODO: Select the closest nodes as the commit quorum and do majority commit.
	if COMMIT_QUORUM_SIZE+1 < len(rf.peers) {
		rf.pendingCommitQuorum = rf.getNearestNodes()
		rf.pendingQuorumChange = true
		rf.pendingQuorumChangeIndex = lastIndex + 1
		entry := Log{
			Term:  rf.CurrentTerm,
			Index: lastIndex + 1,
			Type:  NO_OP,
			Configuration: NoOpEntry{
				LeaderId:     rf.me,
				CommitQuorum: rf.pendingCommitQuorum,
			},
		}
		rf.Logs = append(rf.Logs, entry)
		rf.persist()
		go rf.quorumAdapter()
	}

}

func (rf *Raft) getNearestNodes() []int {
	// nodes id are synonymous to zone. Zones are arranged in the form of a zone.
	commitQuorum := make([]int, 0)
	for i := range COMMIT_QUORUM_SIZE {
		//fmt.Println(rf.me, " Nearby Node: ", rf.peers[rf.me].NearByNodes[i])
		commitQuorum = append(commitQuorum, rf.peers[rf.me].NearByNodes[i])
	}
	//fmt.Println(rf.me, "Nearest Node quorum: ", commitQuorum)
	// commit quorum will be in sorted state. except for 2 node quorum i.e COMMIT_QUORUM_SIZE = 1
	// sort.Slice(commitQuorum, func(i, j int) bool {
	// 	return commitQuorum[i] < commitQuorum[j]
	// })
	return commitQuorum
}

// Sending append entries to followers in parallel

func (rf *Raft) sendAppendEntries(term, quorumType int) {
	// //fmt.Println("Leader: ", rf.me, " Quorum Type: ", quorumType, " Commit Quorum: ", rf.CommitQuorum)
	if quorumType == COMMIT_QUORUM_ONLY && len(rf.CommitQuorum) > 0 && COMMIT_QUORUM_SIZE+1 < len(rf.peers) && !rf.pendingQuorumChange {
		for _, value := range rf.CommitQuorum {
			if value == rf.me {
				continue
			}
			go rf.appendEntrySender(term, value)
			// fmt.Print("CommitQuorum Type, send rpc to: ", value)
		}
	} else {
		for index := range rf.peers {
			if index != rf.me {
				go rf.appendEntrySender(term, index)
			}
		}
	}

}

// fallBackToMajority is called when a commit-quorum member failed to take
// entries up to lastIndex that are not yet committed: the other peers are sent
// those entries so a majority can commit them instead. It broadcasts once per
// new uncommitted index, and not to the failed member, whose own sender keeps
// retrying it. Previously every failed attempt broadcast to all peers,
// including the failed one, whose new sender failed and broadcast again with no
// backoff, flooding the live followers. Call with rf.mu held; returns the
// peers sent to.
func (rf *Raft) fallBackToMajority(term, failedPeer, lastIndex int) []int {
	if lastIndex <= rf.fallbackIndex {
		return nil // already broadcast; the heartbeat keeps delivering it
	}
	rf.fallbackIndex = lastIndex
	fmt.Println(rf.me, " Commit-quorum member", failedPeer, "failed; sending entries up to", lastIndex, "to all peers")
	var sent []int
	for p := range rf.peers {
		if p != rf.me && p != failedPeer {
			sent = append(sent, p)
			go rf.appendEntrySender(term, p)
		}
	}
	return sent
}

// check if the request can be retried
func (rf *Raft) shouldRetry(serialNumber int64, term, peer, lastEntryIndex int) (bool, int) {
	// if !rf.retry || rf.role != Leader || rf.CurrentTerm != term || serialNumber < rf.reqSerialMap[peer] || rf.killed() {
	// 	return false,
	// }
	// return true
	if !rf.retry || rf.role != Leader || rf.CurrentTerm != term || rf.killed() {
		return false, NULL_VALUE
	}
	if lastEntryIndex > rf.commitIndex && slices.Index(rf.CommitQuorum, peer) != -1 {
		return true, ALL_NODES
	}
	if serialNumber < rf.reqSerialMap[peer] {
		return false, NULL_VALUE
	}
	return true, ONLY_PEER
}

func (entry *AppendEntriesArgs) lastEntryIndex() int {
	if l := len(entry.Entries); l > 0 {
		return entry.Entries[l-1].Index
	}
	return NULL_VALUE // empty request or heartbeat
}

// Actual AppendEntries sender for a follower.
func (rf *Raft) appendEntrySender(term, peer int) {
send:
	rf.mu.Lock()
	lablog.Debug(rf.me, lablog.Heart, "commit index %d, next indexes: %v", rf.commitIndex, rf.nextIndex)
	if term != rf.CurrentTerm || rf.role != Leader || rf.killed() {
		rf.mu.Unlock()
		return
	}
	if (len(rf.snapShotCache) > 0 && (rf.nextIndex[peer] < rf.snapShotCache[0].Index)) || (rf.nextIndex[peer] <= rf.LastIncludedIndex && len(rf.snapShotCache) == 0) {
		// TODO: Send snapshot
		i := rf.reqSerialMap[peer] + 1
		rf.reqSerialMap[peer] = i
		go rf.installSnapshotSender(term, peer)
		rf.mu.Unlock()
		return
	}
	args := rf.prepareAppendEntriesRequest(peer)
	if args == nil {
		rf.mu.Unlock()
		return
	}
	i := rf.reqSerialMap[peer] + 1
	rf.reqSerialMap[peer] = i
	divisor := 1
	if l := len(args.Entries); l > 0 {
		divisor = l
	}
	rf.mu.Unlock()
	reply := new(AppendEntriesReply)

	var startTime = time.Now()
	// Each attempt gets its own reply, result channel and context: cancelling
	// on timeout stops the transport retrying an attempt we have given up on,
	// and a late result can never be read as a later attempt's.
	ctx, cancel := context.WithCancel(context.Background())
	okChan := make(chan bool, 1) // buffered: the send never blocks or is lost
	go func() { okChan <- rf.sendAppendEntry(ctx, peer, args, reply) }()

	select {
	case <-time.After(RPC_TIMEOUT_DURATION):
		cancel()
		//fmt.Println(rf.me, " Leader failed append entries for the follower after timeout ", peer)
		rf.mu.Lock()
		if rf.role == Leader && rf.CurrentTerm == term {
			// TODO: Check with prof if this is fine or should divide with the entries size
			// rf.ewmavgMap[peer].addValue(float64((time.Now().UnixNano() - startTime)))
			rf.ewmavgMap[peer].addValue(float64(1500 * 1000000)) // max timeout value -> higher ewma.

			rf.unansweredRPCCount[peer] = rf.unansweredRPCCount[peer] + 1
			rf.sendWakeOnQuorumChangeChannel(peer)
		}
		retry, quorumType := rf.shouldRetry(i, term, peer, args.lastEntryIndex())
		if !retry {
			rf.mu.Unlock()
			return
		}
		if quorumType == ALL_NODES {
			rf.fallBackToMajority(term, peer, args.lastEntryIndex())
			if i < rf.reqSerialMap[peer] {
				rf.mu.Unlock() // a newer sender to this peer carries on
				return
			}
		}
		rf.mu.Unlock()
		// retry
		////fmt.Println("Leader:  ", rf.me, " Timeout for the follower: ", peer)
		// go rf.appendEntrySender(term, peer)
		time.Sleep(20 * time.Millisecond)
		goto send
	case ok := <-okChan:
		cancel()
		// end := time.Now().UnixNano()
		// if !timer.Stop() {
		// ////fmt.Println("Leader:  ", rf.me," Timer not stopped: ", peer)
		// 	<-timer.C
		// }
		rf.mu.Lock()

		if rf.role != Leader || rf.CurrentTerm != args.Term || rf.killed() {
			rf.mu.Unlock()
			return
		}
		if !ok {
			rf.unansweredRPCCount[peer] = rf.unansweredRPCCount[peer] + 1
			rf.ewmavgMap[peer].addValue(float64(1500 * 1000000)) // max timeout value -> higher ewma.
			rf.sendWakeOnQuorumChangeChannel(peer)
			// retry
			// //fmt.Println(rf.me, " Leader failed append entries for the follower after timeout ", peer, ", start ", startTime, ", end: ", end)

			retry, quorumType := rf.shouldRetry(i, term, peer, args.lastEntryIndex())
			if !retry {
				rf.mu.Unlock()
				return
			}
			if quorumType == ALL_NODES {
				rf.fallBackToMajority(term, peer, args.lastEntryIndex())
				if i < rf.reqSerialMap[peer] {
					rf.mu.Unlock() // a newer sender to this peer carries on
					return
				}
			}
			rf.mu.Unlock()
			time.Sleep(FAST_FAILURE_RETRY_DELAY)
			goto send
			// return
		}
		// defer rf.mu.Unlock()
		//  || rf.reqSerialMap[peer] != i
		if reply.Term > rf.CurrentTerm {
			rf.becomeFollower(reply.Term)
			rf.persist()
			rf.resetElectionTimeout()
			rf.mu.Unlock()
			return

		}
		rf.ewmavgMap[peer].addValue(float64(time.Since(startTime).Nanoseconds() / int64(divisor)))
		rf.unansweredRPCCount[peer] = 0
		if !reply.Success {
			if reply.XLen != NULL_VALUE {
				// follower's log is too short
				rf.nextIndex[peer] = reply.XLen
			} else {
				rf.nextIndex[peer] = reply.XIndex
			}
			// resend the rpc or install snapshot request with newly received nextIndex value.
			rf.mu.Unlock()
			goto send

		} else {
			if len(args.Entries) != 0 {
				rf.nextIndex[peer] = max(args.PrevLogIndex+len(args.Entries)+1, rf.nextIndex[peer])
				rf.matchIndex[peer] = max(args.PrevLogIndex+len(args.Entries), rf.matchIndex[peer])
			}
			// TODO: Test for async commit
			rf.checkCommit()
			rf.mu.Unlock()
		}

	}
}

// Prepare AppendEntries request for a follower. Only used when nextIndex[peer] is greater or equal to LastIncludedIndex
func (rf *Raft) prepareAppendEntriesRequest(peer int) *AppendEntriesArgs {
	a, _ := rf.getLastLogIndexAndTerm()
	lablog.Debug(rf.me, lablog.Heart, "Preparing append entries request for follower %d with next index %d, and my last log index %d", peer, rf.nextIndex[peer], a)
	if rf.nextIndex[peer] > rf.LastIncludedIndex {
		prevIndex := rf.nextIndex[peer] - 1
		prevTerm := rf.LastIncludedTerm
		if prevIndex-1-rf.LastIncludedIndex >= 0 {
			prevTerm = rf.Logs[prevIndex-1-rf.LastIncludedIndex].Term
		}
		temp := rf.Logs
		if prevIndex > rf.LastIncludedIndex {
			temp = rf.Logs[prevIndex-rf.LastIncludedIndex:]
		}
		entries := make([]Log, len(temp))
		copy(entries, temp)
		temp = nil
		args := &AppendEntriesArgs{
			Term:         rf.CurrentTerm,
			LeaderId:     rf.me,
			PrevLogIndex: prevIndex,
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: rf.commitIndex,
		}
		// lablog.Debug(rf.me, lablog.Heart, "Append entries request: %v for the follower %d with next index %d", *args, peer, rf.nextIndex[peer])
		return args
	}
	if len(rf.snapShotCache) > 0 && rf.nextIndex[peer] > rf.snapShotCache[0].Index && rf.nextIndex[peer] <= rf.snapShotCache[len(rf.snapShotCache)-1].Index {
		lablog.Debug(rf.me, lablog.Heart, "Preparing append entries request for the follower %d with next index %d using cache, cache first index %d, cache last index %d and last included index %d", peer, rf.nextIndex[peer], rf.snapShotCache[0].Index, rf.snapShotCache[len(rf.snapShotCache)-1].Index, rf.LastIncludedIndex)
		prevIndex := rf.nextIndex[peer] - 1
		i := 0
		for ; i < len(rf.snapShotCache); i++ {
			if rf.snapShotCache[i].Index == prevIndex {
				break
			}
		}
		prevTerm := rf.snapShotCache[i].Term
		var temp []Log
		if i+1 >= len(rf.snapShotCache) {
			temp = rf.Logs
		} else {
			temp = append(temp, rf.snapShotCache[i+1:]...)
			temp = append(temp, rf.Logs...)
		}
		entries := make([]Log, len(temp))
		copy(entries, temp)
		temp = nil
		args := &AppendEntriesArgs{
			Term:         rf.CurrentTerm,
			LeaderId:     rf.me,
			PrevLogIndex: prevIndex,
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: rf.commitIndex,
		}
		// lablog.Debug(rf.me, lablog.Heart, "Append entries request using cache: %v for the follower %d with next index %d", *args, peer, rf.nextIndex[peer])
		return args
	}
	go rf.installSnapshotSender(rf.CurrentTerm, peer)
	return nil

}

func (rf *Raft) findLastEntryForXTerm(term, index int) int {
	// TODO: Maybe use binary search here, and while log compaction use lastIncluded

	return NULL_VALUE
}

// checkCommit advances commitIndex to the last entry of this term held by the
// whole commit quorum or by a majority. Call with rf.mu held.
//
// The leader counts as a holder only up to durableIndex: with batching, Start
// leaves entries unsaved until the batcher runs, and a heartbeat or retry can
// replicate them first. The commit quorum path always needs the leader's copy,
// because the election rule accepts the last leader's vote in place of a
// quorum member's, so the last leader must still have the entry after a crash.
//
// TODO: DO the check in a new go routine?
func (rf *Raft) checkCommit() {
	// if pending commit quorum -> use majority commit
	// else use commit quorum.
	// //fmt.Println(rf.me, " Leader Checking the committer, commit Index: ", rf.commitIndex, " last applied: ", rf.lastApplied, "last index and term", len(rf.Logs))
	for _, v := range slices.Backward(rf.Logs) {
		commitQuorumSatisfied := false
		index := v.Index
		term := v.Term
		leaderSaved := rf.durableIndex >= index
		count := 0
		if leaderSaved {
			count = 1
		}
		if leaderSaved && !rf.pendingQuorumChange && len(rf.CommitQuorum) > 0 {
			// check match index of the commit quorum if it
			// //fmt.Println("Checking commit quorum for commit")
			quorumCount := 0
			for _, peer := range rf.CommitQuorum {
				if rf.matchIndex[peer] >= index {
					quorumCount += 1
				} else {
					break
				}
			}
			if quorumCount == COMMIT_QUORUM_SIZE {
				commitQuorumSatisfied = true
			}
			// //fmt.Println("Quorum Count ", quorumCount)
		}
		if !commitQuorumSatisfied {
			// //fmt.Println("Checking majority quorum for commit")
			for peer := range rf.matchIndex {
				if rf.matchIndex[peer] >= index {
					count += 1
				}
			}
		}

		// TODO: Might have to change i to index while working with compaction.
		lablog.Debug(rf.me, lablog.RaftCondNotify, "Leader commit index %d, last applied %d, index %d, term %d, currentTerm %d", rf.commitIndex, rf.lastApplied, index, term, rf.CurrentTerm)
		if (commitQuorumSatisfied || count >= (len(rf.peers)/2)+1) && term == rf.CurrentTerm && index > rf.commitIndex {
			// Resetting the values of commit quorum.
			if rf.pendingQuorumChange && rf.pendingQuorumChangeIndex != NULL_VALUE && index >= rf.pendingQuorumChangeIndex {
				//fmt.Println("Pending Commit quorum: ", rf.pendingCommitQuorum)
				rf.CommitQuorum = rf.pendingCommitQuorum
				// The no-op was appended in this term, and a leader keeps its term.
				rf.CommitQuorumIndex, rf.CommitQuorumTerm = rf.pendingQuorumChangeIndex, rf.CurrentTerm
				rf.pendingQuorumChange = false
				rf.pendingQuorumChangeIndex = NULL_VALUE
				rf.pendingCommitQuorum = make([]int, 0)
				rf.persist()
				fmt.Println("Commit quorum changed successfully!, time: ", time.Now().UnixNano(), " commit quorum: ", rf.CommitQuorum)
			}
			// //fmt.Println("Commit using commit quourm: ", commitQuorumSatisfied, " Pending change: ", rf.pendingQuorumChange, "Commit quorum len: ", len(rf.CommitQuorum))
			lablog.Debug(rf.me, lablog.Commit, "Updating the commit index to index %d", index)
			rf.commitIndex = index
			lablog.Debug(rf.me, lablog.RaftCondNotify, "Broadcast to notify committer in leader committer for commit index %d and last applied %d", rf.commitIndex, rf.lastApplied)
			rf.applyCond.Cond.Broadcast()
			break
		}
		if index <= rf.commitIndex {
			break
		}
	}
}

// Actual RPC call for AppendEntries.
func (rf *Raft) sendAppendEntry(ctx context.Context, server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.rpcServer.CallOnceContext(ctx, server, "Raft.AppendEntries", args, reply)
	return ok
}

func (rf *Raft) heartBeatTicker() {
	for !rf.killed() {
		time.Sleep(LEADER_HEARTBEAT_TIME * time.Millisecond)
		rf.mu.Lock()
		// TODO: may be use a timer later on for easy of use and reset.
		if rf.role == Leader {
			////////fmt.Println("Me sending append entries", rf.me)
			lablog.Debug(rf.me, lablog.HeartBeatLeader, "*********** Sending heartbeats to the followers HeartBeatTicker *******************")
			term := rf.CurrentTerm
			rf.sendAppendEntries(term, ALL_NODES)
			// //fmt.Println(rf.me, " Sending heartbeat")
			// //fmt.Println("Math indexes: ", rf.matchIndex)
			rf.mu.Unlock()
		} else {
			rf.mu.Unlock()
			return
		}
	}
}

/*
**************************************************************************************************************************
       	    	 	 	 	 	 	 	 	Utils Region
**************************************************************************************************************************
*/

func (rf *Raft) getLastLogIndexAndTerm() (int, int) {
	length := len(rf.Logs)
	if length > 0 {
		entry := rf.Logs[length-1]
		return entry.Index, entry.Term
	}
	return rf.LastIncludedIndex, rf.LastIncludedTerm

}

func (rf *Raft) isRPCLogUpToDate(rpcIndex, rpcTerm int) bool {
	lastIndex, lastTerm := rf.getLastLogIndexAndTerm()
	// if lastIndex <= rpcIndex && lastTerm <= rpcTerm {
	// 	return true
	// }
	if lastTerm < rpcTerm {
		return true
	}
	if lastTerm == rpcTerm && lastIndex <= rpcIndex {
		return true
	}
	return false
}

func (rf *Raft) findXIndex(prevLogIndex, term int) int {
	// TODO: check while working on log compaction.
	// TODO: Update to binary search here
	// for i := prevLogIndex - 1; i >= 0; i-- {
	// 	if rf.Logs[i].Term != term {
	// 		return rf.Logs[i+1].Index
	// 	}
	// }
	// return prevLogIndex
	for i := prevLogIndex - 1; i >= 0; i-- {
		if rf.Logs[i].Term != term {
			return rf.Logs[i+1].Index
		}
	}
	return rf.LastIncludedIndex + 1
}

/*
**************************************************************************************************************************
       	    	 	 	 	 	 	 	 	Follower Region
**************************************************************************************************************************
*/

// Follower's Handler for append entries.
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	// lablog.Debug(rf.me, lablog.Heart, "Received AppendEntries Req %v,and commit index %d", args, rf.commitIndex)
	// defer time.Sleep(time.Duration(rf.me*rf.rand.Intn(10)) * time.Millisecond)

	reply.Success = false
	reply.Term = rf.CurrentTerm
	if args.Term < rf.CurrentTerm || rf.killed() {
		rf.mu.Unlock()
		return
	}
	// Deferred calls run in reverse: the election timer is reset under rf.mu,
	// then the state is written outside it, before the reply is sent.
	defer rf.persistAndUnlock()
	defer rf.resetElectionTimeout()
	if args.Term > rf.CurrentTerm || (rf.CurrentTerm == args.Term && rf.role != Follower) {
		rf.becomeFollower(args.Term)
		// doPersist = true
	}
	rf.LeaderId = args.LeaderId
	rf.LastKnownLeader = args.LeaderId
	reply.Term = rf.CurrentTerm
	// TODO: Test.

	// find the entry at index args.PrevLogIndex at followers log.
	lastLogIndex, _ := rf.getLastLogIndexAndTerm()
	// leader's log is way ahead of follower's log. Follower doesn't have PrevLogIndex
	if args.PrevLogIndex > lastLogIndex {
		reply.XLen = lastLogIndex + 1
		// lablog.Debug(rf.me, lablog.Heart, "args.PrevLogIndex > lastLogIndex Rejecting AppendEntries Req %v, lastLogIndex %d, LastIncludedINDEX %d and resp %v", args, lastLogIndex, rf.LastIncludedIndex, *reply)
		return
	}
	if rf.LastIncludedIndex > args.PrevLogIndex {
		reply.XIndex = rf.LastIncludedIndex + 1
		reply.XLen = NULL_VALUE
		reply.XTerm = NULL_VALUE
		// lablog.Debug(rf.me, lablog.Heart, "rf.LastIncludedIndex > args.PrevLogIndex Rejecting AppendEntries Req %v, LastIncludedTerm %d > PrevLogIndex %d and resp %v", args, rf.LastIncludedIndex, args.PrevLogIndex, *reply)
		return
	}
	matchTerm := rf.LastIncludedTerm
	matchIndex := 0
	if args.PrevLogIndex > rf.LastIncludedIndex {
		matchIndex = args.PrevLogIndex - 1 - rf.LastIncludedIndex // -1 as Raft Log index is actual array index + 1
		matchTerm = rf.Logs[matchIndex].Term
		// lablog.Debug(rf.me, lablog.Heart, "args.PrevLogIndex > rf.LastIncludedIndex Found matchTerm %d, matchIndex %d, arg Index %d, args Term %d and log %v", matchTerm, rf.Logs[matchIndex],args.PrevLogIndex, args.PrevLogTerm, rf.Logs)

	}
	if matchTerm != args.PrevLogTerm {
		// find the first index of the conflicting term.
		XIndex := rf.findXIndex(matchIndex, matchTerm)
		if XIndex == 0 {
			XIndex = 1
		}
		reply.XIndex = XIndex
		lablog.Debug(rf.me, lablog.Heart, "matchTerm != args.PrevLogTerm matchTerm %d, matchIndex %d, args.PrevIndex %d, args.PrevTerm %d", matchTerm, matchIndex, args.PrevLogIndex, args.PrevLogTerm)
		// lablog.Debug(rf.me, lablog.Heart, "matchTerm != args.PrevLogTerm Rejecting AppendEntries Req %v, XINDEX %d and resp %v", args, XIndex, *reply)
		reply.XTerm = matchTerm
		reply.XLen = NULL_VALUE
		return
	}

	reply.Success = true
	reply.Term = rf.CurrentTerm
	// iterate over the logs, find conflicting entries and remove all the entries after conflict index
	i, j := args.PrevLogIndex-rf.LastIncludedIndex, 0
	var conflict bool = false
	entriesLen := len(args.Entries)
	for ; i < len(rf.Logs) && j < entriesLen; i, j = i+1, j+1 {
		// lablog.Debug(rf.me, lablog.Heart, "Comparing %d Log: %v, %d Req Entry: %v", i, rf.Logs[i], j, args.Entries[j])
		if rf.Logs[i].Term != args.Entries[j].Term {
			conflict = true
			// doPersist = true
			break
		}
	}
	if conflict {
		rf.Logs = rf.Logs[:i]
	}
	rf.Logs = append(rf.Logs, args.Entries[j:]...)
	for ; j < len(args.Entries); j++ {
		entry := args.Entries[j]
		////fmt.Println("entry type : ", entry.Type)
		if entry.Type == NO_OP {
			////fmt.Println("NO_OP entry: ", entry)
			no_op := entry.Configuration
			rf.CommitQuorum = no_op.CommitQuorum
			rf.CommitQuorumIndex, rf.CommitQuorumTerm = entry.Index, entry.Term
		}
		// rf.Logs = append(rf.Logs, entry)
	}
	// if j != entriesLen {
	// 	// doPersist = true
	// }

	// if args.LeaderCommit != rf.commitIndex {
	lastIndex, _ := rf.getLastLogIndexAndTerm()
	rf.commitIndex = max(rf.commitIndex, min(lastIndex, args.LeaderCommit))
	// }
	// lablog.Debug(rf.me, lablog.Heart, "Appended entry success, args %v", args)
	if rf.commitIndex > rf.lastApplied {
		lablog.Debug(rf.me, lablog.Heart, "Follower Broadcast to notify committer in append entries, commit index %d and last applied %d", rf.commitIndex, rf.lastApplied)
		rf.applyCond.Cond.Broadcast()
	}

	lablog.Debug(rf.me, lablog.Heart, "Processed AppendEntries and commit index %d and log %v", rf.commitIndex, rf.Logs)

}

// becomeFollower moves to term as a follower. The vote belongs to a term, so it
// is cleared only when the term increases (Rule E4 step 2); a candidate that
// steps down within its own term keeps its self-vote, or it could vote twice
// in that term.
func (rf *Raft) becomeFollower(term int) {
	if term > rf.CurrentTerm {
		rf.VotedFor = NULL_VALUE
	}
	rf.CurrentTerm = term
	rf.role = Follower
	rf.matchIndex = nil
	rf.nextIndex = nil
	rf.reqSerialMap = nil
	rf.unansweredRPCCount = nil
	rf.ewmavgMap = nil
	rf.snapShotCache = make([]Log, 0)
}

/*
**************************************************************************************************************************
       	    	 	 	 	 	 	 	 	Common Region
**************************************************************************************************************************
*/

func (rf *Raft) committer() {
	defer close(rf.applyCh)
	for !rf.killed() {
		lablog.Debug(rf.me, lablog.RaftLock, "Calling the lock before main loop committer")
		rf.mu.Lock()
		lablog.Debug(rf.me, lablog.RaftLock, "Got the lock before main loop committer")

		for !rf.killed() && rf.commitIndex == rf.lastApplied && !rf.pendingSnapshot {
			// TODO: add cond wait here.
			// DPrintf("time: %v, me: %d going to sleep in committer")
			lablog.Debug(rf.me, lablog.Heart, "Going to sleep on wait in committer")
			rf.applyCond.Cond.Wait()
			lablog.Debug(rf.me, lablog.Heart, "Waking up in committer")
		}
		if rf.killed() {
			rf.mu.Unlock()
			return
		}

		if rf.pendingSnapshot {
			apply := ApplyMsg{}
			snap := make([]byte, len(rf.snapshot))
			copy(snap, rf.snapshot)
			// if rf.lastApplied < rf.pendingSnapshotLastIndex {
			apply = ApplyMsg{
				SnapshotValid: true,
				Snapshot:      snap,
				SnapshotTerm:  rf.pendingSnapshotLastTerm,
				SnapshotIndex: rf.pendingSnapshotLastIndex,
			}

			// }
			rf.commitIndex = max(rf.commitIndex, rf.pendingSnapshotLastIndex)
			rf.lastApplied = max(rf.lastApplied, rf.pendingSnapshotLastIndex)
			// rf.LastIncludedIndex = rf.pendingSnapshotLastIndex
			// rf.LastIncludedTerm = rf.pendingSnapshotLastTerm
			lablog.Debug(rf.me, lablog.Snap, "Applied snapshot, lastIncludedIndex %d, lastIncludedTerm %d, lastApplied %d and commitIndex %d", rf.pendingSnapshotLastIndex, rf.pendingSnapshotLastTerm, rf.lastApplied, rf.commitIndex)
			rf.snapshot = nil
			rf.pendingSnapshot = false
			rf.pendingSnapshotLastIndex = 0
			rf.pendingSnapshotLastTerm = 0
			rf.skipSnapshot = false
			// rf.commitIndex = max(rf.commitIndex, rf.)
			rf.mu.Unlock()
			if apply.SnapshotValid {
				rf.applyCh <- apply
			}

			rf.mu.Lock()
			lablog.Debug(rf.me, lablog.Snap, "Applied snapshot successfully, lastIncludedIndex %d, lastIncludedTerm %d, valid %v, lastApplied %d and commitIndex %d", apply.SnapshotIndex, apply.SnapshotTerm, apply.SnapshotValid, rf.lastApplied, rf.commitIndex)

		}

		for rf.lastApplied < rf.commitIndex && !rf.pendingSnapshot {
			rf.lastApplied++
			lablog.Debug(rf.me, lablog.Heart, "Applying %d, commit index %d", rf.lastApplied, rf.commitIndex)
			apply := ApplyMsg{
				CommandValid: true, //rf.Logs[rf.lastApplied-rf.LastIncludedIndex-1].Type == CLIENT_OPERATION, // false for the NoOp command as it should be applied to the application state.
				Command:      rf.Logs[rf.lastApplied-rf.LastIncludedIndex-1].Command,
				CommandIndex: rf.Logs[rf.lastApplied-rf.LastIncludedIndex-1].Index,
				Type:         rf.Logs[rf.lastApplied-rf.LastIncludedIndex-1].Type,
			}
			lablog.Debug(rf.me, lablog.Heart, "Applying %d, last applied %d, commit index %d, and apply message %v", rf.lastApplied, rf.lastApplied, rf.commitIndex, apply)
			rf.mu.Unlock()
			rf.applyCh <- apply
			rf.mu.Lock()
		}

		rf.mu.Unlock()
	}

}

/*
* Snapshot Region
 */

// installSnapshotSender brings peer up to this leader's snapshot. Every
// heartbeat to a peer that needs one calls it, so it does nothing while an
// earlier transfer to that peer is still running: a snapshot can take longer
// to send than the heartbeat interval, and the copies would pile up.
func (rf *Raft) installSnapshotSender(term, peer int) {
	rf.mu.Lock()
	// The term check lets a new leadership start its own transfer while one
	// from an earlier term has yet to notice that it is over.
	if rf.role != Leader || rf.CurrentTerm != term || rf.snapshotSending[peer] == term {
		rf.mu.Unlock()
		return
	}
	rf.snapshotSending[peer] = term
	rf.mu.Unlock()

	installed := rf.transferSnapshot(term, peer)

	rf.mu.Lock()
	if rf.snapshotSending[peer] == term {
		delete(rf.snapshotSending, peer)
	}
	rf.mu.Unlock()
	if installed {
		go rf.appendEntrySender(term, peer) // the entries after the snapshot
	}
}

// transferSnapshot sends the snapshot until peer has it, and reports whether
// it was installed. It gives up when the peer no longer needs it, rejects it,
// or this node stops leading term. Each attempt sends the latest snapshot.
func (rf *Raft) transferSnapshot(term, peer int) bool {
retry:
	rf.mu.Lock()
	// Only leaders send the install snapshot rpc,
	// The routine can be scheduled later than expected. so check the term.
	if rf.role != Leader || rf.CurrentTerm != term || rf.killed() {
		rf.mu.Unlock()
		return false
	}
	//fmt.Println(rf.me, " Sending snapshot to the follower ", peer)
	nextIndex := rf.nextIndex[peer]
	if nextIndex > rf.LastIncludedIndex {
		// snapshot was already installed
		rf.mu.Unlock()
		return false
	}
	args := new(InstallSnapshotArgs)
	args.Term = rf.CurrentTerm
	args.LeaderId = rf.me
	args.LastIncludedIndex = rf.LastIncludedIndex
	args.LastIncludedTerm = rf.LastIncludedTerm
	args.Data = rf.persister.ReadSnapshot()
	args.CommitQuorum = append([]int(nil), rf.CommitQuorum...)
	args.CommitQuorumIndex, args.CommitQuorumTerm = rf.CommitQuorumIndex, rf.CommitQuorumTerm
	rf.mu.Unlock()
	lablog.Debug(rf.me, lablog.Snap, "Sending install snapshot to the follower %d, with LastIncludedIndex %d and LastIncluded Term %d", peer, args.LastIncludedIndex, args.LastIncludedTerm)
	startTime := time.Now()
	// Per attempt, as in appendEntrySender: a fresh reply (an abandoned attempt
	// may still decode into its own), a buffered result channel, and a context
	// cancelled once the attempt is over.
	reply := new(InstallSnapshotReply)
	ctx, cancel := context.WithCancel(context.Background())
	okChan := make(chan bool, 1)
	go func() { okChan <- rf.sendInstallSnapshot(ctx, peer, args, reply) }()
	select {
	case <-time.After(SNAPSHOT_TIMEOUT_DURATION):
		cancel()
		rf.mu.Lock()
		if rf.role == Leader && rf.CurrentTerm == term {
			rf.unansweredRPCCount[peer] = rf.unansweredRPCCount[peer] + 1
			rf.ewmavgMap[peer].addValue(float64(1500 * 1000000)) // max timeout value -> higher ewma.
			rf.sendWakeOnQuorumChangeChannel(peer)
		}
		rf.mu.Unlock()
		//fmt.Println(rf.me, " retrying snapshot for the follower ", peer)
		time.Sleep(20 * time.Millisecond)
		goto retry
	case ok := <-okChan:
		cancel()
		rf.mu.Lock()
		if args.Term != rf.CurrentTerm || rf.role != Leader {
			// stale request or leadership has passed.
			rf.mu.Unlock()
			return false
		}
		if !ok {
			// update the counter
			// retry
			// check the
			//fmt.Println(rf.me, " retrying snapshot for the follower ", peer)
			// max timeout value -> higher ewma.
			rf.ewmavgMap[peer].addValue(float64(1500 * 1000000)) // max timeout value -> higher ewma.
			if !rf.retry {
				rf.mu.Unlock()
				return false
			}

			rf.unansweredRPCCount[peer] = rf.unansweredRPCCount[peer] + 1
			rf.sendWakeOnQuorumChangeChannel(peer)
			rf.mu.Unlock()
			time.Sleep(FAST_FAILURE_RETRY_DELAY)
			goto retry
		}
		if reply.Term > rf.CurrentTerm {
			rf.becomeFollower(reply.Term)
			rf.persist()
			rf.resetElectionTimeout()
			rf.mu.Unlock()
			return false
		}

		rf.ewmavgMap[peer].addValue(float64(time.Since(startTime).Nanoseconds()))
		if !reply.Success {
			rf.mu.Unlock()
			return false
		}
		// update match and next index
		nextIndex, matchIndex := rf.nextIndex[peer], rf.matchIndex[peer]
		rf.nextIndex[peer] = max(nextIndex, args.LastIncludedIndex+1)
		rf.matchIndex[peer] = max(matchIndex, args.LastIncludedIndex)
		lablog.Debug(rf.me, lablog.Snap, "Install Snapshot successful for the follower %d, next index %d and match index %d", peer, rf.nextIndex[peer], rf.matchIndex[peer])
		rf.mu.Unlock()
		return true
	}
}

// args *AppendEntriesArgs, reply *AppendEntriesReply
func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	// Runs last: term, vote and leader changes are written before the reply is
	// sent, on every path. SaveStateAndSnapshot below already wrote the full
	// install path's state, and an unchanged state costs no second write.
	defer rf.persistAndUnlock()
	a, b := rf.getLastLogIndexAndTerm()
	lablog.Debug(rf.me, lablog.Snap, "Got install snapshot request from the leader with lastIncludedIndex %d and LastIncludedIndex %d, my lastIndex %d and lastTerm %d", args.LastIncludedIndex, args.LastIncludedTerm, a, b)
	reply.Term = rf.CurrentTerm
	if args.Term < rf.CurrentTerm || rf.killed() {
		reply.Success = false
		return
	}
	defer rf.resetElectionTimeout()
	if args.Term > rf.CurrentTerm || (args.Term == rf.CurrentTerm && rf.role != Follower) {
		rf.becomeFollower(args.Term)
	}
	reply.Term = rf.CurrentTerm
	rf.LeaderId = args.LeaderId
	rf.LastKnownLeader = args.LeaderId
	// Rule C8/S4: take the leader's commit quorum if it was announced later
	// than the one we hold. Done even when the snapshot itself is not needed:
	// the no-op may be gone from both logs, so this is the only way to learn it.
	if rf.commitQuorumFresher(args.CommitQuorumTerm, args.CommitQuorumIndex) {
		rf.CommitQuorum = append([]int(nil), args.CommitQuorum...)
		rf.CommitQuorumIndex, rf.CommitQuorumTerm = args.CommitQuorumIndex, args.CommitQuorumTerm
	}

	if args.LastIncludedIndex <= rf.LastIncludedIndex || args.LastIncludedIndex <= rf.lastApplied {
		// already snapshotted till index args.LastIncludedIndex.
		reply.Success = true
		return
	}
	//
	// remove the log up to the index in the req
	// persist the snapshot and the state to disk
	// send wake on the conditional variable.
	// Rule S5: entries after the snapshot are kept only if our entry at its last
	// index is the one it covers. If that is from another term, what follows
	// belongs to a history the cluster abandoned.
	lastIndex, _ := rf.getLastLogIndexAndTerm()
	if args.LastIncludedIndex >= lastIndex ||
		rf.Logs[args.LastIncludedIndex-rf.LastIncludedIndex-1].Term != args.LastIncludedTerm {
		rf.Logs = make([]Log, 0)
		lablog.Debug(rf.me, lablog.Snap, "Discarding whole log: args.LastIncludedIndex %d, LastLogIndex %d", args.LastIncludedIndex, lastIndex)
	} else {
		// discard entries through the index args.LastIncluded index and keep the entries proceeding it.
		i := 0
		for ; i < len(rf.Logs); i++ {
			if rf.Logs[i].Index == args.LastIncludedIndex {
				break
			}
		}
		rf.Logs = rf.Logs[i+1:]
		lablog.Debug(rf.me, lablog.Snap, "Discarding the logs from the index %d, args.LastIncludedIndex %d, and  LastLogIndex %d", i+1, args.LastIncludedIndex, lastIndex)
	}
	rf.snapshot = args.Data
	rf.snapShotCache = make([]Log, 0)
	rf.LastIncludedTerm = args.LastIncludedTerm
	rf.LastIncludedIndex = args.LastIncludedIndex
	rf.pendingSnapshot = true
	rf.pendingSnapshotLastIndex = args.LastIncludedIndex
	rf.pendingSnapshotLastTerm = args.LastIncludedTerm
	rf.commitIndex = max(rf.commitIndex, args.LastIncludedIndex)
	rf.lastApplied = args.LastIncludedIndex
	lablog.Debug(rf.me, lablog.Snap, "Install snapshot successful, LastIncludedIndex %d, LastIncludedTerm %d, CommitIndex %d, and LastAppliedIndex %d", rf.LastIncludedIndex, rf.LastIncludedTerm, rf.commitIndex, rf.lastApplied)
	seq, encodedState := rf.nextPersistedState()
	rf.persister.SaveStateAndSnapshot(seq, encodedState, args.Data)
	rf.applyCond.Cond.Broadcast()
	reply.Success = true
}

// commitQuorumFresher reports whether a commit quorum announced at (term,
// index) is newer than the one this node holds. Log positions are ordered by
// term, then index, as in Raft's log comparison.
func (rf *Raft) commitQuorumFresher(term, index int) bool {
	if term != rf.CommitQuorumTerm {
		return term > rf.CommitQuorumTerm
	}
	return index > rf.CommitQuorumIndex
}

func (rf *Raft) sendInstallSnapshot(ctx context.Context, server int, args *InstallSnapshotArgs, reply *InstallSnapshotReply) bool {
	ok := rf.rpcServer.CallOnceContext(ctx, server, "Raft.InstallSnapshot", args, reply)
	return ok
}

func (rf *Raft) quorumAdapter() {
	// timer := time.NewTimer(QUORUM_CHECK_TIME)
	////fmt.Println("Inside the quorum adapter")
	for !rf.killed() {
		// TODO: Add select for the quorum change channel.
		// TODO: if leader was part of the commit quorum then change the quorum immediately.  consider the nearest nodes. or
		//
		// //fmt.Println("Quourm going into select")
		select {
		case <-time.After(QUORUM_CHECK_TIME):
			//fmt.Println("Quourm adapter timer")
		case <-rf.quorumChangeChan:
			fmt.Println("Quourm adapter wake")
		}
		// //fmt.Println("Quourm adapter timer outside select")
		// if timer is still active. stop it.
		rf.mu.Lock()
		//fmt.Println("Match indexes: ", rf.matchIndex)
		//fmt.Println("Current commit quourm", rf.CommitQuorum, " Pending commit quorum", rf.pendingCommitQuorum, " Pending quorum index", rf.pendingQuorumChangeIndex, " Commit index", rf.commitIndex)
		if rf.role != Leader || rf.killed() {
			rf.mu.Unlock()
			return
		}
		// //fmt.Println("Time reset done")
		// check if the commit quorum is maintaining the latency requirements.
		if rf.pendingQuorumChangeIndex != NULL_VALUE || rf.pendingQuorumChange {
			rf.mu.Unlock()
			continue
		}
		meetsLatencyRequirement := true
		for _, value := range rf.CommitQuorum {
			// if leader was part of the commit quorum, we need to change the quorum.
			if value == rf.me || rf.ewmavgMap[value].getAvg() > RESPONSE_LATENCY_REQUIREMENT || rf.unansweredRPCCount[value] >= MAX_UNANSWERED_RPC {
				meetsLatencyRequirement = false
				break
			}
		}
		fmt.Println(rf.CommitQuorum, " Meets Latency req: ", meetsLatencyRequirement, " EWMA: ", rf.ewmavgMap)
		if !meetsLatencyRequirement || len(rf.CommitQuorum) == 0 {
			// find the fastest quorum -> priority queue
			heap := make([]EwmaEntry, 0)
			for _, value := range rf.ewmavgMap {
				heap = append(heap, value)
			}
			var newCommitQuorum []int
			sort.Slice(heap, func(i, j int) bool {
				return rf.latencyScore(heap[i].id) < rf.latencyScore(heap[j].id)
			})
			for i := 0; i < COMMIT_QUORUM_SIZE && i < len(heap); i++ {
				newCommitQuorum = append(newCommitQuorum, heap[i].id)
			}

			// check if the newly selected quorum is equal to the old quorum
			// This could happen if the previous quorum is still the fastest and doesn't maintain latency requirements.
			slices.Sort(newCommitQuorum)
			if checkSliceEquals(newCommitQuorum, rf.CommitQuorum) {
				// no need to change the quorum as they are equal.
				rf.mu.Unlock()
				continue
			}
			// append the entry to the log.
			// keep track of the index
			// update the metadata fields
			// maybe make commit quorum nil or empty
			lastLogIndex, _ := rf.getLastLogIndexAndTerm()
			fmt.Println(rf.me, " Leader changing commit quorum: ", newCommitQuorum, " time: ", time.Now().UnixNano())
			fmt.Println(rf.me, " Leader changing EWMA Map: ", rf.ewmavgMap)

			noOpEntry := NoOpEntry{
				LeaderId:     rf.me,
				CommitQuorum: newCommitQuorum,
			}
			// //fmt.Println(noOpEntry)
			entry := Log{
				Term:          rf.CurrentTerm,
				Index:         lastLogIndex + 1,
				Type:          NO_OP,
				Configuration: noOpEntry,
			}
			rf.Logs = append(rf.Logs, entry)
			rf.pendingQuorumChange = true
			rf.pendingQuorumChangeIndex = lastLogIndex + 1
			rf.pendingCommitQuorum = newCommitQuorum
			rf.persist()
			rf.sendAppendEntries(rf.CurrentTerm, ALL_NODES)
			// //fmt.Println("Match indexes: ", rf.matchIndex)
		}
		rf.mu.Unlock()

	}
}

// latencyScore ranks a follower for commit-quorum selection (Rule C3, checklist
// item 10): its response-time EWMA in nanoseconds, plus one RPC timeout for
// every RPC it has left unanswered in a row. Lower is better. The count is
// scaled to time: added raw, as before, a count of a few units against an
// average of tens of milliseconds never changed the order.
func (rf *Raft) latencyScore(peer int) float64 {
	penalty := float64(rf.unansweredRPCCount[peer]) * float64(RPC_TIMEOUT_DURATION.Nanoseconds())
	return rf.ewmavgMap[peer].getAvg() + penalty
}

func checkSliceEquals(first, second []int) bool {
	if len(first) != len(second) {
		return false
	}

	for i := range first {
		if first[i] != second[i] {
			return false
		}
	}

	return true

}

func (rf *Raft) sendWakeOnQuorumChangeChannel(peer int) {
	// check if peer is part of commit quorum
	// if yes check if wake should be sent.
	// if idx := slices.IndexFunc(rf.CommitQuorum, func(c int) bool { return c == "key1" }
	// //fmt.Println("peer: ", peer, " commit quorum: ", rf.CommitQuorum, "unanswered count: ", rf.unansweredRPCCount[peer])
	if slices.Index(rf.CommitQuorum, peer) == -1 {
		return
	}
	if rf.unansweredRPCCount[peer] >= MAX_UNANSWERED_RPC && rf.pendingQuorumChangeIndex == NULL_VALUE {
		// //fmt.Println(rf.me, " Leader, sending wake to quorum change channel.")
		go func(peer int) {
			fmt.Println(rf.me, "Leader sending wake to change the crashed follower: ", peer, " commit quorum")
			// time.Sleep(1 * time.Millisecond)
			select {
			case rf.quorumChangeChan <- true:
			default:
			}
		}(peer)
	}
}

func init() {
	labgob.Register(NoOpEntry{})
	labgob.Register(AppendEntriesArgs{})
	labgob.Register(AppendEntriesReply{})
	labgob.Register(RequestVoteArgs{})
	labgob.Register(RequestVoteReply{})
	labgob.Register(Log{})
	deadlock.Opts.Disable = true
	deadlock.Opts.PrintAllCurrentGoroutines = false

	// deadlock.Opts.PrintAllCurrentGoroutines = true
}
