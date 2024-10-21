type Raft struct {
	mu	sync.Mutex //lock to ptotect shared access to this peer's
	peers	[]*labrpc.ClientEnd // RPC end points of all peers
	persister	*Persister	// Object to hold this peer's persisted state
	me	int	//this peer's index into peers[]
	dead int32	//set by Kill()

	// your data here (2A, 2B, 2C)
	// Look at the paper's figure2 for a description of what
	// state a raft server must

	state ServerState
	lastReceive time.time

	//persistent
	currentTerm int
	votedFor int
	log []logEntry

	// volatile
	commitIndex int
	lastAppiled int

	// volatile leaders
	nextIndex []int
	matchIndex []int

}

func (rf *Raft)GetState()(int, bool) {
	var term int
	var isleader bool
	// your code here 2A
	term = rf.currentTerm
	isleader = rf.state == leader
	return term, isLeader

}

func (rf *Raft) perisit() {

}

func (rf *Raft) readPerisit(data []byte) {
	if data == nil || len(data)
}

func (rf *Raft) perisit() {

}

func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.state = Dead
}

func (rf *Raft) Killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}
 
func Make(peers []*labrpc.ClientEnd, me int, persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	// your initialization code here(2A, 2B, 2C)

	rf.state = Follower
	rf.currentTerm = 0
	rf.votedFor = -1
	rf.lastReceive = time.Now()
	go rf.LeaderElection()
	DPrintf("%d initialized", rf.me)
	rf.readPersist(persister.ReadRaftState())
	return rf
}

func (rf *Raft) getLastLogEntry() LogEntry {
	if len(rf.log) > 0 {
		return rf.log[len(rf.log)-1]
	}else {
		return LogEntry {
			Index: -1,
			Term:- -1,
		}
	}
}


func (rf *Raft) LeaderElection() {
	for {
		electionTimeout := ElectionInterval + randIntn(200)
		startTim := time.Now()
		time.Sleep(time.Duration(electionTimeout) * time.MilliSecond)
		rf.mu.Lock()
		if rf.state == Dead {
			rf.mu.Unlock()
			return
		}
		if rf.lastReceive.Before(startTime) {
			if rf.state != Leader {
				DPrintf("%d kicks off election", rf.me)
				do rf.KickofElection()
			}
		}
		rf.mu.Unlock()
	}
}

func (rf *Raft) KickofElection() {
	rf.mu.Lock()
	rf.lastReceive = time.Now()
	rf.ConvertToCandidate()
	lastlogEntry := rf.getLastLogEntry()
	args := RequestVoteArgs{rf.currentTerm, rf.me, lastlogEntry, Index, }
	numVote := 1
	rf.mu.Unlock()
	for i:=0; i<len(rf.peers); i++ {
		if i != rf.me {
			go func(p int) {
				reply := RequestVoteReply{}
				ok := rf.sendRequestVote(p, &argsm &reply)
				if !ok {
					return
				}
				rf.mu.Lock()
				defer rf.mu.Unlock()
				if reply.Term >= rf.currentTerm {
					rf.ConvertToFollower(reply.Term)
					return
				}
				if reply.voteGranted {
					
				}
			}
		}
	}

}

func (rf *Raft) ConvertToFollower(newTerm int) {
	// rf.mu.Lock()
	// defer rf.mu.Unlock()
	rf.state = Follower
	rf.currentTerm = newTerm
	rf.votedFor = -1
	rf.lastReceive = time.Now()
}

func (rf *Raft) ConvertToCandidate() {
	// rf.mu.Lock()
	// defer rf.mu.Unlock()
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.lastReceive = time.Now()
}

func (rf *Raft) ConvertToLeader() {
	// rf.mu.Lock()
	// defer rf.mu.Unlock()
	rf.state = Leader
	rf.lastReceive = time.Now()
}