package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	//	"bytes"

	"math/rand"
	"sync"
	"time"

	//	"6.5840/labgob"
	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

	//Presistent state on all servers
	currentTerm int
	votedFor    int
	log         []LogEntry

	// Volatile state on all servers
	commitIndex int
	lastApplied int

	// Volatile state on Leaders
	nextIndex  []int
	matchIndex []int

	//
	state                   State
	electionTimeout         time.Time
	electionTimeoutDuration time.Duration

	applyCh   chan raftapi.ApplyMsg
	applyCond *sync.Cond
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int

	PrevLogTerm int
	Entries     []LogEntry

	LeaderCommit int
}

type LogEntry struct {
	Command interface{}
	Term    int
	Index   int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	var term int
	var isleader bool
	// Your code here (3A).
	term = rf.currentTerm
	isleader = (rf.state == Leader)
	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).

}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	Term        int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = -1
	}

	if rf.votedFor == -1 || rf.votedFor == args.CandidateId {
		rf.votedFor = args.CandidateId
		rf.resetElectionTimer()
		reply.VoteGranted = true
	}

	lastLog := rf.log[len(rf.log)-1]
	tobeVoted := args.LastLogTerm > lastLog.Term ||
		(args.LastLogTerm == lastLog.Term && args.LastLogIndex >= lastLog.Index)

	if !tobeVoted {
		reply.VoteGranted = false
		return
	}

	reply.Term = rf.currentTerm

}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)

	if !ok {
		return false
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	if reply.Term > rf.currentTerm {
		rf.state = Follower
		rf.currentTerm = reply.Term
		rf.votedFor = -1
		return false
	}

	if rf.state != Candidate || rf.currentTerm != args.Term {
		return false
	}
	return reply.VoteGranted
}

func (rf *Raft) startElection() {
	rf.mu.Lock()
	rf.state = Candidate
	rf.currentTerm++
	currentTerm := rf.currentTerm
	rf.votedFor = rf.me
	lastlogIndex := rf.log[len(rf.log)-1].Index
	lastlogTerm := rf.log[len(rf.log)-1].Term
	rf.resetElectionTimer()
	rf.mu.Unlock()

	args := RequestVoteArgs{
		Term:         currentTerm,
		CandidateId:  rf.me,
		LastLogIndex: lastlogIndex,
		LastLogTerm:  lastlogTerm,
	}

	var voted = 1
	for i := 0; i < len(rf.peers); i++ {
		if i == rf.me {
			continue
		}

		go func(server int) {
			var reply RequestVoteReply
			granted := rf.sendRequestVote(server, &args, &reply)

			if !granted {
				return
			}
			rf.mu.Lock()
			if rf.state != Candidate || rf.currentTerm != currentTerm {
				rf.mu.Unlock()
				return
			}

			if reply.VoteGranted {
				voted++
			}

			won := voted > len(rf.peers)/2
			if won {
				rf.state = Leader

				lastIndex := len(rf.log) - 1
				for i := range rf.nextIndex {
					rf.nextIndex[i] = lastIndex + 1
					rf.matchIndex[i] = 0
				}

				rf.matchIndex[rf.me] = lastIndex
			}

			rf.mu.Unlock()

			if won {
				rf.broadcastHeartbeat()
			}
		}(i)

	}
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	term := -1
	isLeader := true

	// Your code here (3B).
	rf.mu.Lock()
	if rf.state != Leader {
		isLeader = false
		rf.mu.Unlock()
		return index, term, isLeader
	}
	index = len(rf.log)
	term = rf.currentTerm
	rf.log = append(rf.log, LogEntry{Command: command, Term: term})
	rf.mu.Unlock()

	return index, term, isLeader
}

func (rf *Raft) ticker() {
	for true {

		// Your code here (3A)
		// Check if a leader election should be started.
		rf.mu.Lock()
		state := rf.state
		timeOut := time.Since(rf.electionTimeout) >= rf.electionTimeoutDuration
		rf.mu.Unlock()
		if state == Leader {
			rf.broadcastHeartbeat()
			for i := 0; i < len(rf.peers); i++ {
				if i != rf.me {
					go rf.sendAppendEntries(i)
				}
			}
		} else if state != Leader {
			if timeOut {
				rf.startElection()
			}
		}
		// pause for a random amount of time between 50 and 350
		// milliseconds.
		// ms := 50 + (rand.Int63() % 300)

		time.Sleep(100 * time.Millisecond)
	}
}

func (rf *Raft) updateCommitIndex() {
	for i := len(rf.log) - 1; i > rf.commitIndex; i-- {
		count := 1
		for j := 0; j < len(rf.peers); j++ {
			if rf.matchIndex[j] >= i && j != rf.me {
				count++
			}
		}
		if count > len(rf.peers)/2 && rf.log[i].Term == rf.currentTerm {
			rf.commitIndex = i
			break
		}
	}
}

func (rf *Raft) sendAppendEntries(server int) {
	// 1 lock&unlock, get current state and rpc args
	rf.mu.Lock()
	nextindex := rf.nextIndex[server]
	prevLogIndex := nextindex - 1
	prevLogTerm := rf.log[prevLogIndex].Term
	entries := append([]LogEntry{}, rf.log[nextindex:]...)

	args := AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderId:     rf.me,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}

	rf.mu.Unlock()

	// 2 send rpc
	var reply AppendEntriesReply
	ok := rf.peers[server].Call("Raft.AppendEntries", &args, &reply)
	if !ok {
		return
	}

	// 3 lock, handle the response
	rf.mu.Lock()

	// 4 check the Term in the Reply
	if reply.Term > rf.currentTerm {
		rf.currentTerm = reply.Term
		rf.state = Follower
		rf.votedFor = -1
		rf.mu.Unlock()
		return
	}

	// 5 check the current state is valid or not
	if rf.state != Leader || rf.currentTerm != args.Term {
		rf.mu.Unlock()
		return
	}

	// 6 TODO: other action
	retry := false
	if reply.Success {
		newMatchIndex := prevLogIndex + len(entries)
		newNextIndex := newMatchIndex + 1

		if newMatchIndex > rf.matchIndex[server] {
			rf.matchIndex[server] = newMatchIndex
		}
		if newNextIndex > rf.nextIndex[server] {
			rf.nextIndex[server] = newNextIndex
		}

		oldCommitIndex := rf.commitIndex
		rf.updateCommitIndex()
		if rf.commitIndex > oldCommitIndex {
			rf.applyCond.Broadcast()
		}

		rf.mu.Unlock()
		return
	} else {
		// if the reply is old
		if rf.nextIndex[server] == prevLogIndex+1 {
			rf.nextIndex[server]--
			retry = true
		}
	}

	rf.mu.Unlock()
	if retry {
		go rf.sendAppendEntries(server)
	}
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}

	if args.PrevLogIndex > len(rf.log)-1 {
		reply.Success = false
		reply.Term = rf.currentTerm
		return
	}

	if args.PrevLogTerm != rf.log[args.PrevLogIndex].Term {
		reply.Success = false
		reply.Term = rf.currentTerm
		return
	}

	rf.state = Follower
	rf.resetElectionTimer()

	for i, entry := range args.Entries {
		curIndex := args.PrevLogIndex + 1 + i

		if curIndex >= len(rf.log) {
			rf.log = append(rf.log, args.Entries[i:]...)
			break
		}

		if rf.log[curIndex].Term != entry.Term {
			rf.log = rf.log[:curIndex]
			rf.log = append(rf.log, args.Entries[i:]...)
			break
		}
	}

	if args.LeaderCommit > rf.commitIndex {
		lastLogIndex := len(rf.log) - 1

		rf.commitIndex = min(args.LeaderCommit, lastLogIndex)
		rf.applyCond.Broadcast()
	}
	// rf.resetElectionTimer()
	reply.Success = true
	reply.Term = rf.currentTerm
}

func (rf *Raft) resetElectionTimer() {
	rf.electionTimeout = time.Now()

	ms := 300 + rand.Int63n(200)
	rf.electionTimeoutDuration = (time.Duration(ms) * time.Millisecond)
}

func (rf *Raft) sendHeartbeat(server int) {
	rf.mu.Lock()
	isLeader := (rf.state == Leader)

	if !isLeader {
		rf.mu.Unlock()
		return
	}

	args := AppendEntriesArgs{
		Term:     rf.currentTerm,
		LeaderId: rf.me,
		Entries:  nil,
	}
	rf.mu.Unlock()

	var reply AppendEntriesReply
	ok := rf.peers[server].Call("Raft.AppendEntries", &args, &reply)

	if !ok {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state != Leader || rf.currentTerm != args.Term {
		return
	}

	if rf.currentTerm < reply.Term {
		rf.currentTerm = reply.Term
		rf.state = Follower
		rf.votedFor = -1
	}

}

func (rf *Raft) broadcastHeartbeat() {
	rf.mu.Lock()
	isLeader := (rf.state == Leader)
	rf.mu.Unlock()

	if !isLeader {
		return
	}

	for index := range rf.peers {
		if index == rf.me {
			continue
		}
		go rf.sendHeartbeat(index)
	}
}

func (rf *Raft) applier() {
	for {
		// 1 lock
		rf.mu.Lock()
		// 2 cond.wait
		for rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}

		// 3 check the index
		// 4 action
		rf.lastApplied++
		applyMsg := raftapi.ApplyMsg{
			CommandValid: true,
			Command:      rf.log[rf.lastApplied].Command,
			CommandIndex: rf.lastApplied,
		}
		rf.mu.Unlock()

		rf.applyCh <- applyMsg

	}
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *tester.Persister, applyCh chan raftapi.ApplyMsg) raftapi.Raft {
	rf := &Raft{}
	rf.mu.Lock()
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.state = Follower
	rf.votedFor = -1
	rf.log = append(rf.log, LogEntry{Command: nil, Term: 0, Index: 0})
	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	rf.applyCh = applyCh
	rf.applyCond = sync.NewCond(&rf.mu)
	go rf.applier()
	// rf.mu.Lock()
	rf.resetElectionTimer()
	rf.mu.Unlock()
	// rf.mu.Unlock()
	// Your initialization code here (3A, 3B, 3C).

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()

	return rf
}
