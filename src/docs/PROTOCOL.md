# FDRaft Protocol Specification

**Source:** Ishaan Gulati, *A Scalable Leader Based Consensus Algorithm*, M.S. Thesis, Virginia Tech, August 10, 2023 (`Gulati_I_T_2023-2`).

**FDRaft** (Flexible Dynamic Raft) extends Raft with **latency-aware, reduced-size commit quorums**. Commit membership is chosen dynamically from followers’ response-time history (EWMA) and unanswered-RPC counts, while election rules are strengthened so commit and election quorums still intersect.

This document restates the protocol as presented in Chapter 3 of the thesis: system model, state, RPCs, phase rules, quorum adaptation, snapshots, and safety/liveness.

---

## 1. Goals and intuition

Raft (and Flexible-Paxos-style thrifty quorums) force the leader to wait on a fixed commit set. In heterogeneous or multi-datacenter deployments, a single slow or distant follower in that set dominates commit latency.

FDRaft keeps Raft’s leader-driven log model, but:

1. Commits client entries with a **small, dynamic commit quorum** (size configured at cluster start).
2. Selects that quorum from followers with the **lowest EWMA response times** (and few unanswered RPCs).
3. Falls back to **majority commit** when the commit quorum is unhealthy or while a quorum change is in flight.
4. Strengthens **election winning conditions** so a new leader must obtain a majority **and** at least one vote from the current commit quorum **or** the last known leader—preserving leader completeness.

Elections remain rare; the common path is fast commit on nearby replicas.

Reported evaluation (thesis): about **2× throughput** and **~55% lower latency** vs Raft in healthy conditions; substantial gains vs vanilla Flexible-Raft under slow/crashed commit-quorum members.

---

## 2. System model

| Assumption | Meaning |
|---|---|
| Processes | Fixed set of *N* nodes (static membership in the thesis). |
| Communication | Asynchronous message passing / RPC; no shared memory, no global clock. |
| Failures | Crash-stop and network partitions. Non-faulty nodes never deviate from the protocol (crash-fault model, not Byzantine). |
| Messages | May be delayed arbitrarily; the network provides enough synchrony for rounds to terminate (FLP-style caveat). |
| Storage | Each node has stable storage for persistent Raft/FDRaft state across crashes. |
| Fault tolerance (stated) | System can tolerate **\|commit quorum\| − 1** node failures for commit via the reduced quorum; elections still need a majority plus CQ/leader intersection. |

---

## 3. Roles, terms, and high-level phases

As in Raft, each node is in one of:

- **Follower**
- **Candidate**
- **Leader**

Time is divided into monotonically increasing **terms**. At most one leader is intended per term.

The protocol has two phases:

1. **Election** — choose a leader whose log is at least as up-to-date as any committed entry.
2. **Replication / commit** — leader appends client commands, replicates them, and advances `CommitIndex` when a commit rule is satisfied.

---

## 4. State variables

### 4.1 Persistent state (all nodes)

| Variable | Meaning |
|---|---|
| `CurrentTerm` | Highest term observed; initialized to `0`. |
| `VotedFor` | Candidate id voted for in `CurrentTerm`, or `null`. |
| `Log[]` | Append-only at the leader; each entry stores `{term, command}` (index starts at 1). |
| `CommitQuorum[]` | Latest known commit quorum membership, or `null`. |
| `LastKnownLeader` | Id of last known leader, or `null`. |
| `LastIncludedTerm` / `LastIncludedIndex` | Snapshot boundary (or `null`). |
| `CommitQuorumIndex` / `CommitQuorumTerm` | Log index/term of the committed (or announced) commit-quorum change entry (thesis typo: “CommitQuourm…”). |

> **Implementation note (fd-raft):** all of the above are stored in one checksummed write-ahead log per node (`wal.go`, `persister.go`); see §15.1. Every change is durable before the node acts on it: before a vote or an `AppendEntries`/`InstallSnapshot` reply is sent, and before a candidate asks for votes. The one exception is the leader's own new entries, covered in the Rule R6 note. `CommitQuorumIndex`/`CommitQuorumTerm` are `0,0` when no quorum has been announced; `VotedFor`, `LastKnownLeader` use `-1` for `null`. The vote is cleared only when the term increases (`becomeFollower`), never on a same-term step-down.

### 4.2 Volatile state (all nodes)

| Variable | Meaning |
|---|---|
| `CommitIndex` | Highest index known committed (init `0`). |
| `LastApplied` | Highest index applied to the state machine (init `0`). |

### 4.3 Volatile state (leader only)

| Variable | Meaning |
|---|---|
| `NextIndex[f]` | Next log index to send to follower *f* (init `lastLogIndex + 1`). |
| `MatchIndex[f]` | Highest index known replicated on *f* (init `0`). |
| `PendingCommitQuorum[]` | Candidate ids for the next commit quorum, or `null`. |
| (impl.) response-time EWMA, unanswered-RPC counters | Used to score followers for quorum selection. |

---

## 5. Quorum definitions and intersection

Let:

- \(N\) = cluster size
- \(\textit{Majority} = \lceil (N+1)/2 \rceil\)
- \(CQ\) = current commit quorum set, with configured size \(k = |CQ|\) (typically \(k < \textit{Majority}\))
- \(EQ\) = election quorum (the set of votes needed to become leader)

### Rule Q1 — Commit (normal path)

An entry may be committed if **every** member of \(CQ\) has stored it (agreement of the full commit quorum), **or** a **majority** of the whole cluster has stored it.

Operationally (thesis §3.2.2–3.2.3):

- For ordinary client entries, the leader **sends AppendEntries first to \(CQ\)** and advances `CommitIndex` when the CQ commit rule (or majority fallback) holds.
- Committed entries are **lazy-replicated** to non-CQ followers on subsequent heartbeats.
- While a **commit-quorum change** is underway, the leader uses the **majority commit rule** for both the no-op CQ-change entry and client entries.

### Rule Q2 — Election (FDRaft strengthening)

A candidate wins term \(T\) iff:

1. It receives **at least a majority** of votes in term \(T\), **and**
2. Either:
   - `LastKnownLeader == null` (bootstrap / no prior leader), **or**
   - it received a vote from `LastKnownLeader`, **or**
   - `commitQuorumSatisfied(votesReceived)` — at least one vote from a member of the current `CommitQuorum`.

Follower-side vote granting is unchanged from Raft (term + log up-to-date checks). The **candidate’s win condition** is what changes.

> **Implementation note (fd-raft):** the code is stricter than the thesis text in condition 1 and adds a third way to win (`startElection`, `commitQuorumVoteSatisfied`, `pessimisticVoteQuorumSatisfied` in `raft.go`):
>
> - With `LastKnownLeader == null`, or when the cluster is too small for a reduced quorum (\(k + 1 \ge N\)), plain Raft applies: `votesCount ≥ Majority`.
> - The CQ / last-leader branch requires **strictly more than** `Majority` votes (e.g. 4 of 5), not `≥`. This is a deliberate protocol choice, not a bug.
> - **Pessimistic branch:** `votesCount > N − k` also wins, with no CQ knowledge needed. Any \(N-k+1\) voters must include a member of *any* \(k\)-sized CQ (pigeonhole), so the intersection in Rule Q3 holds even if the candidate's `CommitQuorum` is stale.
>
> Consequence: once a leader has existed, a 5-node cluster with \(k=1\) cannot elect a new leader with 2 nodes down.

### Rule Q3 — Intersection rationale

Because client commits may live only on \(CQ\) until heartbeats catch up the rest of the cluster, a pure majority election could elect a leader that never saw those commits. Requiring a CQ (or last-leader) vote forces \(EQ \cap CQ \neq \emptyset\) (or intersection with the prior leader who holds the commits), restoring **leader completeness**.

### Rule Q4 — Fault-tolerance note

With a reduced CQ, commit progress via CQ fails if any CQ member is down until the leader adapts the quorum (majority-committed CQ change) or falls back to majority commit. The thesis states tolerance of \(|CQ|-1\) failures in the CQ sense and relies on MTTF / rare concurrent failures for availability arguments.

---

## 6. RPC interfaces

### 6.1 `RequestVote`

**Request**

| Field | Meaning |
|---|---|
| `Term` | Candidate’s current term |
| `LastLogIndex` | Index of candidate’s last log entry |
| `LastLogTerm` | Term of that entry |

**Response**

| Field | Meaning |
|---|---|
| `VoteGranted` | Whether the vote was granted |
| `Term` | Follower’s current term |

*(Candidate id is implied by the RPC caller / `candidateId` in Algorithm 2.)*

### 6.2 `AppendEntries`

**Request**

| Field | Meaning |
|---|---|
| `Term` | Leader’s current term |
| `LeaderId` | Leader identity |
| `PrevLogIndex` | Index preceding new entries |
| `PrevLogTerm` | Term at `PrevLogIndex` |
| `Entries[]` | Log entries to append (empty = heartbeat) |
| `LeaderCommit` | Leader’s `CommitIndex` |

**Response**

| Field | Meaning |
|---|---|
| `Term` | Follower’s current term |
| `Success` | Whether the consistency check / append succeeded |
| `ConflictIndex` | On failure: index used for fast log backtracking |
| `ConflictTerm` | On failure: conflicting term at that region |

> **Implementation note (fd-raft):** the reply fields are `XTerm`, `XIndex`, `XLen`. `XLen = lastLogIndex + 1` is set when the follower's log is too short (and `XIndex` is unset); otherwise `XLen = -1` and `XIndex`/`XTerm` describe the conflicting term.

### 6.3 `InstallSnapshot`

**Request**

| Field | Meaning |
|---|---|
| `Term` | Leader’s term |
| `LastIncludedIndex` | Last index covered by the snapshot |
| `LastIncludedTerm` | Term of that entry |
| `Data` | Snapshot bytes |
| `CommitQuorum[]` | Leader’s current CQ |
| `CommitQuorumIndex` | Index of CQ entry in leader’s log |
| `CommitQuorumTerm` | Term of that CQ entry |

**Response**

| Field | Meaning |
|---|---|
| `Term` | Follower’s current term |

> **Implementation note (fd-raft):** the request also carries `LeaderId`; the reply adds `Success`, false only when the request's term is stale.

---

## 7. Leader election rules

### Rule E1 — Initialization

On boot, a node is a **follower** with `CurrentTerm = 0` and empty/`null` `CommitQuorum`.

### Rule E2 — Election timeout

Each follower/candidate maintains a **randomized no-contact timeout**. The timeout is reset on:

- a valid heartbeat (`AppendEntries` from a current-term leader), or
- a valid vote request that causes the follower to vote.

### Rule E3 — Becoming a candidate

When the timeout fires, the node:

1. Increments `CurrentTerm`
2. Votes for itself (`VotedFor = self`, `votesCount = 1`)
3. Becomes **candidate**
4. Resets its election timer
5. Sends `RequestVote` in parallel to all other servers

### Rule E4 — Granting a vote (follower)

On `RequestVote(candidateId, candidateTerm, candidateLogIndex, candidateLogTerm)`:

1. If `candidateTerm < CurrentTerm` → reject (`false`, `CurrentTerm`).
2. If `candidateTerm > CurrentTerm` → set `VotedFor = null`, `CurrentTerm = candidateTerm` (persist).
3. If already voted for another candidate in this term → reject.
4. **Log up-to-date check** (Raft): reject if candidate’s last entry is strictly less up-to-date than the follower’s, where “more up-to-date” means:
   - higher last-log term, or
   - same last-log term and longer log (larger last index).
5. Otherwise grant: `VotedFor = candidateId`, reset election timeout, return `true`.

At most **one vote per term** per node (election safety).

### Rule E5 — Winning the election (candidate) — FDRaft-specific

While `state = candidate`:

- Count votes for the current term.
- If an RPC arrives from a **valid leader** → become follower.
- If `votesCount ≥ majority` **and** (no last known leader **or** vote from last known leader **or** CQ vote satisfied) → become **leader** (fd-raft uses the stricter thresholds given in the Rule Q2 implementation note):
  - `LastKnownLeader ← self`
  - Choose initial `CommitQuorum ← nearestFollowers` (optimistic latency-aware set of size \(k\))
  - Append a **no-op CQ announcement** entry describing that quorum
  - Initialize `NextIndex[*] = lastLogIndex+1`, `MatchIndex[*] = 0`
  - Send `AppendEntries` (heartbeats / replication) to establish authority

### Rule E6 — Election outcomes besides a win

- **Split vote:** no majority; candidates time out and retry (randomization + odd \(N\) reduce ties).
- **Higher term in a vote response:** candidate steps down to follower and adopts that term.
- **AppendEntries with term ≥ CurrentTerm:** candidate becomes follower.

### Rule E7 — Bootstrap special case

If `CommitQuorum` is null (no prior leader), majority alone elects the first leader (Rule E5’s `lastKnownLeader == nil` branch).

---

## 8. Log replication and commit rules

### Rule R1 — Client append

On a client command, the **leader** appends an entry with the current term to its log and begins replication.

### Rule R2 — Sending `AppendEntries`

For each follower, the leader sends entries starting at `NextIndex[f]`, with consistency metadata `(PrevLogIndex, PrevLogTerm)` and `LeaderCommit`. Empty entries = heartbeat. Heartbeats go to **all** followers at a fixed interval so non-CQ nodes do not start elections.

### Rule R3 — Latency instrumentation

For each RPC, the leader records response time into an EWMA and, on timeout/failure, increments a continuous unanswered-RPC counter. Timed-out RPCs are **retried indefinitely**.

### Rule R4 — Follower handling of `AppendEntries`

1. Reject if `term < CurrentTerm`.
2. If `term > CurrentTerm` or role ≠ follower → become follower for `term`.
3. Reset election timeout.
4. Consistency check on `(PrevLogIndex, PrevLogTerm)`:
   - **Log too short** (`PrevLogIndex > len(log)`): fail; `ConflictIndex = len(log)+1`.
   - **Term mismatch** at `PrevLogIndex`: fail; return `ConflictIndex` / `ConflictTerm` for the conflicting region (first index of that term).
   - **Match:** append/overwrite from `PrevLogIndex+1`; on conflict, truncate conflicting suffix then append leader’s entries.
5. Set `CommitIndex = min(LeaderCommit, len(log))` and apply newly committed entries.

### Rule R5 — Leader handling of responses

1. If response term `> CurrentTerm` → become follower.
2. If response term `≠ CurrentTerm` → ignore.
3. Update EWMA / response-time stats.
4. On **success:** advance `MatchIndex[f]` / `NextIndex[f]`; recompute `CommitIndex = findCommitIndex(MatchIndex)`.
5. On **failure:** set `NextIndex[f] = max(1, ConflictIndex)` and retry.

### Rule R6 — `findCommitIndex` (commit decision)

Advance `CommitIndex` to the highest index \(i\) such that the entry at \(i\) is from the current term (Raft’s current-term restriction is retained in spirit) and either:

- **CQ commit:** every member of `CommitQuorum` has `MatchIndex ≥ i`, or
- **Majority commit:** a majority of servers have `MatchIndex ≥ i`

(used always during CQ change; also as fallback when CQ cannot agree—see limitations).

> **Implementation note (fd-raft):** the leader sends new entries to followers while it is still writing them to its own disk. It tracks the highest index it has saved in this term (`durableIndex`, reset to 0 on election) and counts itself only for entries up to that index:
>
> - **CQ commit** needs every CQ member **and** the leader's own saved copy. With \(k = 1\), a committed entry is therefore on at least two disks.
> - **Majority commit** counts the leader only once its copy is saved. A majority of followers alone is enough.
>
> Only entries from the current term are committed this way (`checkCommit` in `raft.go`); earlier ones are committed along with them.

### Rule R7 — Thrifty send path

For committing client entries under a healthy CQ, the leader may **only wait on CQ** for the commit decision, while still heartbeating everyone. Non-CQ followers catch up asynchronously.

### Rule R8 — New leader no-op

On election win, the leader appends a no-op that carries the chosen commit quorum before serving ordinary client traffic under that CQ (Algorithm 1).

---

## 9. Dynamic commit-quorum change

### Rule C1 — Size

`COMMIT_QUORUM_SIZE = k` is fixed at cluster startup.

### Rule C2 — Scoring followers

EWMA of response time:

\[
\mathrm{EWMA}_t = \lambda\, X_t + (1-\lambda)\,\mathrm{EWMA}_{t-1}
\]

where \(X_t\) is the latest RPC response time (RTT + processing) and \(\lambda\) is the smoothing factor. Continuous unanswered RPC counts also penalize followers.

### Rule C3 — Adapter coroutine

A leader-only periodic task:

1. If role ≠ leader → return.
2. If current CQ still `meetsLatency(commitQuorum)` → return.
3. Else sort followers by latency score; pick the \(k\) fastest as `fastestFollowers`. *(fd-raft: `latencyScore = EWMA + unansweredRPCs × RPC_TIMEOUT`, so each unanswered RPC costs one timeout, 150 ms; a timed-out RPC also feeds a 1500 ms sample into the EWMA.)*
4. Append a **no-op** log entry encoding the new CQ membership.
5. Replicate via `AppendEntries`.

### Rule C4 — Majority commit of CQ changes

The CQ-change no-op is committed with the **majority** rule, not the old CQ. Until that entry commits, the leader continues serving clients under **majority commit**.

### Rule C5 — Adoption timing

- Followers that accept the AppendEntries containing the CQ-change no-op **immediately update** their local `CommitQuorum` copy to the value in the entry.
- The **leader starts using** the new CQ for thrifty commits **only after** the CQ-change entry is committed, then heartbeats the new `CommitIndex` cluster-wide.

### Rule C6 — Why majority-before-use matters

If a leader used a new CQ before majority acknowledgment, a subsequent election might not intersect the CQ that actually holds the latest commits → overwrite of committed entries → violation of state-machine safety. Majority-committing the CQ announcement before use is a **distinct FDRaft requirement** beyond vanilla Flexible-Paxos thrifty quorums.

### Rule C7 — Failure / slowness triggers

When CQ members time out or exceed latency thresholds (unanswered-RPC count above threshold), the adapter selects a new latency-aware CQ. Until adaptation completes, commit falls back to majority.

---

## 10. Snapshots and log compaction

### Rule S1 — Local snapshots

Each node independently snapshots its state machine after applying committed entries, persists `{LastIncludedIndex, LastIncludedTerm}`, and truncates the prefix of the log.

### Rule S2 — When to snapshot

Take a snapshot when

\[
|\mathrm{log}| \ge |\mathrm{previous\ snapshot}| \times \textit{expansionFactor}.
\]

> **Implementation note (fd-raft):** the KV server (`kvServer.go`) takes a snapshot when the write-ahead log file is larger than 90% of `maxraftstate` (1 MB). It checks the size on a timer (at most 100 s, sooner as the log fills up) and whenever more than 500 entries have been applied since the last such check was triggered; reaching 500 entries does not cause a snapshot by itself. The leader keeps the last 20 compacted entries in memory so followers just behind the snapshot boundary can still be served by `AppendEntries`.

### Rule S3 — `InstallSnapshot`

If a follower is so far behind that needed entries were truncated, the leader sends `InstallSnapshot` including CQ metadata.

> **Implementation note (fd-raft):** the leader reads the snapshot from disk for each attempt and verifies its checksum and log position first. If the check fails, the leader stops instead of passing on a damaged snapshot.

### Rule C8 / S4 — CQ update via snapshot

A follower updates its `CommitQuorum` from the snapshot **only if** `(CommitQuorumTerm, CommitQuorumIndex)` in the request is more up-to-date than its local pair.

### Rule S5 — Snapshot application on follower

- If the snapshot conflicts with the follower’s log → discard the log and install the snapshot.
- If the snapshot covers only a prefix → delete covered entries; keep any suffix beyond `LastIncludedIndex`.

---

## 11. Safety and liveness properties

### Property P1 — Election safety

At most one leader per term (one vote per term + majority).

### Property P2 — Leader completeness

If an entry is committed in term \(x\), every leader of term \(y > x\) stores that entry.

**Argument (thesis, proof by contradiction):** Suppose entry \(X\) is CQ-committed in term \(x\) but missing from leader of term \(y > x\). Then all of \(CQ\) stored \(X\). Any election for \(y\) requires a CQ or last-leader vote; that voter still holds \(X\) and only votes for a candidate whose log is at least as up-to-date → the term-\(y\) leader must contain \(X\). Contradiction.

### Property P3 — State machine safety

If any node applies command \(c\) at index \(i\), no other node applies a different command at \(i\). Follows from leader completeness, append-only leader logs, and conflict truncation on followers.

### Property P4 — Log matching (Raft-style)

If two logs contain an entry with the same index and term, all preceding entries are identical (consistency check + conflict repair).

### Liveness L1

The protocol makes progress when there exists a **non-faulty leader** with a **non-faulty commit quorum** (or when majority commit remains feasible during adaptation).

---

## 12. Pseudocode summary (thesis Algorithms 1–6)

### Algorithm 1 — `StartElection` (candidate win condition)

```
state ← candidate
votesCount ← 1; votesReceived ← {me}
currentTerm ← currentTerm + 1
reset election timeout
send RequestVote to all other servers
while state = candidate:
  on vote for current term: count it
  on RPC from valid leader: state ← follower
  if votesCount ≥ majority and
     (lastKnownLeader = nil or
      votesReceived[lastKnownLeader] or
      commitQuorumSatisfied(votesReceived)):
        state ← leader
        lastKnownLeader ← me
        commitQuorum ← nearestFollowers
        append noOp<nearestFollowers, term, index>
        sendAppendEntries()
```

### Algorithm 2 — `RequestVoteRPC` (follower)

Reject stale term; update term; enforce single vote; enforce Raft log freshness; else grant and reset timeout.

### Algorithm 3 — Leader `SendAppendEntries`

Loop while leader: accept client entries; for each server send `AppendEntries(term, prevIndex, prevTerm, entries, commitIndex)`.

### Algorithm 4 — Follower `AppendEntriesRPC`

Term check → become follower if needed → prev-log consistency → append/truncate → advance `commitIndex`.

### Algorithm 5 — Leader `AppendEntriesResp`

Step down on higher term; update EWMA; on success advance match/next and `findCommitIndex`; on failure back up `nextIndex` via `ConflictIndex` and retry.

### Algorithm 6 — `CommitQuorumAdapter`

If CQ misses latency targets, pick \(k\) fastest followers, append CQ no-op, replicate; commit via majority before activating.

---

## 13. Comparison to Raft and Flexible-Raft

| Aspect | Raft | Flexible-Raft (vanilla) | FDRaft |
|---|---|---|---|
| Commit quorum | Majority | Fixed reduced CQ | **Dynamic** reduced CQ via EWMA / unanswered RPCs |
| Election win | Majority + log check | Larger/ intersecting election quorum (Flexible-Paxos style) | Majority **plus** ≥1 CQ or last-leader vote |
| CQ change | N/A | Static | Logged no-op, **majority-committed before use** |
| Slow CQ member | N/A (majority absorbs) | Degrades whole CQ | Adapter replaces member; interim majority commit |
| Heartbeats | All followers | All followers | All followers (authority + catch-up) |

---

## 14. Limitations called out in the thesis

1. A crashed CQ member blocks thrifty commit until majority fallback / CQ reconfiguration.
2. CQ reconfiguration itself needs majority agreement—can be slow in global deployments.
3. Heartbeat interval and snapshot expansion factor must be tuned; too-large heartbeats with aggressive truncation push non-CQ followers onto costly `InstallSnapshot` paths.
4. Membership is static in the presented design (joint consensus left as future work).
5. *(Rule C5 gap, present in both thesis and implementation.)* A follower adopts a CQ no-op as soon as it appends it. If a later leader truncates that still-uncommitted no-op, the follower's `CommitQuorum` is not rolled back and stays stale until the next no-op or `InstallSnapshot` with fresher `(CommitQuorumTerm, CommitQuorumIndex)` reaches it. The last-leader vote branch of Rule Q2 and the pessimistic branch (implementation note) keep elections safe meanwhile.

---

## 15. Implementation notes (thesis §4.1)

Reference implementation (Go): election timeout thread, heartbeat ticker, per-peer RPC threads, state-machine applier, TCP `net/rpc` + `gob`. Open-sourced by the author as `fd-raft`.

### 15.1 Stable storage (fd-raft)

This section describes the current code, not the thesis. Each node has two files in `files/`:

| File | Contents |
|---|---|
| `raft_<id>.wal` | Persistent state of §4.1: term, vote, CQ metadata, snapshot boundary, and the log after it |
| `snapshot_<id>` | State machine (key-value table and per-client duplicate table) up to the snapshot boundary |

**Write-ahead log.** The file is only appended to. Its first frame holds the complete state; each later frame holds only what changed. Every frame has a sequence number and checksums (CRC32C), and is one write followed by one `fsync`. Changes that queue up while the disk is busy are written together as one frame. A snapshot, or the first write after a restart, starts a new file, which is written separately and renamed into place.

**Snapshot file.** A header holds the last log index covered, the data length, and checksums of the data and of the header. The snapshot is written **before** the new log file. A crash between the two leaves a snapshot that is newer than the log; this is safe, because replayed commands are recognised as duplicates. The opposite order could lose entries.

**Recovery.** A node checks both files before it takes part in elections or serves requests:

| Found on restart | Result |
|---|---|
| Last log frame incomplete or damaged (and not the only one) | Treated as a write the crash interrupted, and dropped |
| Damage earlier in the log, or in its first frame | Node refuses to start |
| Snapshot damaged, or ending before the log starts | Node refuses to start |
| Snapshot missing although the log was compacted | Node refuses to start |
| Snapshot newer than the log start | Accepted |

Refusing is necessary for safety: a node that has forgotten a vote or an acknowledged entry breaks the quorum intersection in Rule Q3, and one with an incomplete state machine would return wrong results.

**Failed writes.** If a write or `fsync` fails, for example because the disk is full, the node stops and does not retry.

**Repair.**

- *Damaged or missing snapshot:* replace only `snapshot_<id>` with the snapshot of a healthy node, and keep the node's own `.wal`. A copy that is too old is refused.
- *Damaged log:* there is no safe local repair. Do **not** delete the files and restart the node under the same id: it could help elect a leader that lacks committed entries. Replacing it safely needs membership changes, which are not implemented.

**Limits.**

- Damage to the last log frame *after* it became durable looks the same as an interrupted write, so it is dropped too.
- Files from earlier versions are still read. An old state file is converted on the first write and kept as `raft_<id>.old`. Old snapshot files have no checksum, so damage is noticed only if the data no longer decodes. Earlier versions cannot read the new files.
- `FDRAFT_SYNC_WRITES=0` turns `fsync` off. State then survives a process crash, but not necessarily a power loss. Use the same setting for every system in a comparison.

---

## 16. Normative rule checklist

Use this as a concise “rules of the protocol” list:

1. **Roles:** follower / candidate / leader; terms increase monotonically.
2. **Persistence:** term, vote, log, CQ metadata survive crashes. *(fd-raft: a node that cannot recover them, or its snapshot, refuses to start; see §15.1.)*
3. **Timeouts:** randomized election timeouts; heartbeats reset them.
4. **Vote grant:** ≤1 vote/term; Raft log up-to-date test.
5. **Election win:** majority **∧** (no prior leader ∨ last-leader vote ∨ CQ vote). *(fd-raft: `> majority` for the last-leader/CQ branches, plus the `> N − k` pessimistic branch; see Rule Q2 note.)*
6. **Leader start:** announce CQ via no-op; init next/match indexes; heartbeat all.
7. **Append path:** leader appends; consistency-checked replication; conflict backtracking.
8. **Commit:** full CQ agreement **or** cluster majority; thrifty send to CQ when healthy. *(fd-raft: the leader's own copy counts only once saved, and CQ commit requires it; see Rule R6 note.)*
9. **During CQ change:** majority commit only; activate new CQ only after CQ no-op commits.
10. **CQ selection:** size \(k\) fixed; pick lowest EWMA / fewest unanswered RPCs.
11. **Authority:** heartbeats to **all** nodes even when committing via CQ.
12. **Snapshots:** independent compaction; InstallSnapshot carries CQ freshness metadata.
13. **Safety:** election safety, leader completeness, state-machine safety.
14. **Liveness:** needs a live leader and a live CQ (or majority path).

---

*Apart from the notes marked “fd-raft” and §15.1, this specification is a faithful restatement of Gulati (2023), Chapter 3, for study and implementation. Where the thesis figure text and prose diverge slightly (e.g. field naming `PrevIndex` vs `PrevLogIndex`), Raft-standard names from Figure 3.3 are preferred.*
