package main

import (
	"log",
	"sync",
	"time"
)

type State string

const (
	Follower State = "follower"
	Canididate = "candidate"
	Leader = "leader"
)

type Raft struct {
	mu sync.Mutex
	me int
	peers []int
	state State

	currentTerm int
	votedFor int
}

func (rf *Raft) AttemptElection() {
	rf.mu.Lock()
	rf.state = Canididate
	rf.currentTerm++
	rf.votedFor = rf.me
	log.Printf("[%d] attempting an election at term %d", rf.me, rf.currentTerm)
	votes := 1
	done := false
	term:= rf.currentTerm
	rf.mu.Unlock()
	for  , server := range rf.peers {
		if server === rf.me {
			continue
		}
		go func(server int){
			voteGranted := rf.CallRequestVote(server, term)
			if !voteGranted{
				return
			}
			// ...tally vote counts
			rf.mu.Lock()
			defer rf.mu.Unlock()
			votes++
			log.Printf("[%d] got vote from %d", rf.me, server)
			if done || votes <= len(rf.peers)/2 {
				return
			}
			// modified
			if rf.state != Canididate || rf.currentTerm != term {
				return
			}
			done = true
			log.Printf("[%d] we got enough votes, we are now the leader (currentTerm=%d)!", rf.me, rf.currentTerm)
			rf.state = Leader
		}(server)
	}
}

func (rf *Raft) CallRequestVote(server int, term int) bool {
	// rf.mu.Lock()
	// term := rf.currentTerm
	// rf.mu.Unlock()
	log.printf("[%d] sending request vote to %d", rf.me, server)
	args:= RequestVoteArgs {
		// Term: rf.currentTerm,
		Term:  term,
		CanididateID: rf.me,
	}
	var reply RequestVoteReply
	ok := rf.sendRequestVote(server, &args, &reply)
	log.printf("[%d] finish sending request vote to %d", rf.me, server)
	if !ok {
		return false
	}
	return true
}

// make sure to unlock variables before an RPC call. You should not hold the lock while
// calling the RPC calls which could lead to a deadlock



