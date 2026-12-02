package fdraft

import (
	"context"
	"net/rpc"
	"time"
)

// clerkCallTimeout bounds one Clerk RPC. The KV handler waits as long as its
// node believes it leads, so without it a client can hang on an isolated or
// hung leader. Far above normal latency; on expiry the Clerk tries the next
// server, and a retry reuses the OpId, so a request that did go through is
// not applied twice.
const clerkCallTimeout = 2 * time.Second

type Clerk struct {
	servers map[int]*rpc.Client
	me      int64 // my client id
	leader  int   // remember which server turned out to be the leader for the last RPC
	opId    int   // operation id, increase monotonically
	config  Config
}

func MakeClerk(nodeCount int) *Clerk {
	ck := new(Clerk)
	ck.servers = make(map[int]*rpc.Client)
	ck.config = BuildConfig(nodeCount)
	// You'll have to add code here.
	ck.me = Nrand()
	ck.leader = 0
	ck.opId = 1
	return ck
}

// Fetch the latest value for the key
func (ck *Clerk) Get(key string) string {
	// You will have to modify this function.
	args := &GetArgs{
		Key:      key,
		ClientId: ck.me,
		OpId:     ck.opId,
	}
	ck.opId++
	serverId := ck.leader // send to leader first
	for {
		reply := &GetReply{}
		// ok := ck.servers[serverId].Call("KVServer.Get", args, reply)

		ok := ck.Call(serverId, "KVServer.Get", args, reply)
		if !ok || reply.Err == ErrWrongLeader || reply.Err == ErrShutdown {
			// no reply (reply dropped, network partition, server down, etc.) or
			// wrong leader,
			// try next server
			serverId = (serverId + 1) % len(ck.config.Nodes)
			continue
		}
		if reply.Err == ErrInitElection {
			// sleep for a while, wait for KVServer raft leader election done
			time.Sleep(100 * time.Millisecond)
			continue
		}

		ck.leader = serverId // remember current leader
		if reply.Err == ErrNoKey {
			return ""
		}
		if reply.Err == OK {
			return reply.Value
		}
	}
}

// Put or append a key
func (ck *Clerk) PutAppend(key string, value string, op opType) {
	// You will have to modify this function.
	args := &PutAppendArgs{
		Key:      key,
		Value:    value,
		Op:       op,
		ClientId: ck.me,
		OpId:     ck.opId,
	}
	ck.opId++
	serverId := ck.leader // send to leader first
	for {
		reply := &PutAppendReply{}
		// ok := ck.servers[serverId].Call("KVServer.PutAppend", args, reply)
		ok := ck.Call(serverId, "KVServer.PutAppend", args, reply)
		if !ok || reply.Err == ErrWrongLeader || reply.Err == ErrShutdown {
			// no reply (reply dropped, network partition, server down, etc.) or
			// wrong leader,
			// try next server
			serverId = (serverId + 1) % len(ck.config.Nodes)
			continue
		}
		if reply.Err == ErrInitElection {
			// sleep for a while, wait for KVServer raft leader election done
			time.Sleep(100 * time.Millisecond)
			continue
		}

		ck.leader = serverId // remember current leader
		if reply.Err == OK {
			return
		}
	}
}

func (ck *Clerk) Put(key string, value string) {
	ck.PutAppend(key, value, opPut)
}
func (ck *Clerk) Append(key string, value string) {
	ck.PutAppend(key, value, opAppend)
}

// Call sends one RPC to server id, dialling it if needed. It gives up after
// clerkCallTimeout. A connection that broke or did not answer in time is
// closed and forgotten, so the next call to that server dials afresh; an
// error returned by the handler leaves the connection in use.
func (ck *Clerk) Call(id int, method string, args, reply any) bool {
	client, ok := ck.servers[id]
	if !ok {
		node, err := ck.config.GetAtIndex(id)
		if err != nil {
			return false
		}
		conn, err := dialTCP(node.Address) // bounded by dialTimeout and writeTimeout
		if err != nil {
			return false
		}
		client = rpc.NewClient(conn)
		ck.servers[id] = client
	}
	ctx, cancel := context.WithTimeout(context.Background(), clerkCallTimeout)
	defer cancel()
	// Callers pass a fresh reply per call: an abandoned call may still
	// decode a late response into its own reply.
	err := callWithContext(ctx, client, method, args, reply)
	if err == nil {
		return true
	}
	if _, ok := err.(rpc.ServerError); !ok {
		client.Close()
		delete(ck.servers, id)
	}
	return false
}
