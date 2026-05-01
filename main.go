package main

import (
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

type RequestVoteArgs struct{ Term, CandidateID int }
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct{ Term, LeaderID int }
type AppendEntriesReply struct {
	Term    int
	Success bool
}

type Raft struct {
	mu sync.RWMutex

	id    int
	peers []string

	currentTerm   int
	votedFor      int
	state         State
	lastHeartbeat time.Time
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 1. Reject older terms
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return nil
	}

	rf.lastHeartbeat = time.Now()

	// 2. State Change: If we are a Candidate and see a valid Leader, step down
	if args.Term > rf.currentTerm || rf.state == Candidate {
		fmt.Printf("[STATE] Stepping down to FOLLOWER. Recognized Node %d as Leader for Term %d\n", args.LeaderID, args.Term)
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = -1
	}

	reply.Term = rf.currentTerm
	reply.Success = true
	return nil
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 1. Reject older terms
	if args.Term < rf.currentTerm {
		fmt.Printf("[VOTE] Rejected Node %d for Term %d (My Term is higher: %d)\n", args.CandidateID, args.Term, rf.currentTerm)
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return nil
	}

	// 2. State Change: If candidate has a higher term, step down immediately
	if args.Term > rf.currentTerm {
		fmt.Printf("[STATE] Stepping down to FOLLOWER. Node %d initiated newer Term %d\n", args.CandidateID, args.Term)
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = -1
	}

	reply.Term = rf.currentTerm

	// 3. Grant or Reject based on who we already voted for
	if rf.votedFor == -1 || rf.votedFor == args.CandidateID {
		rf.votedFor = args.CandidateID
		rf.lastHeartbeat = time.Now()
		reply.VoteGranted = true
		fmt.Printf("[VOTE] Granted vote to Node %d for Term %d\n", args.CandidateID, args.Term)
	} else {
		fmt.Printf("[VOTE] Rejected Node %d for Term %d (Already voted for Node %d)\n", args.CandidateID, args.Term, rf.votedFor)
		reply.VoteGranted = false
	}
	return nil
}

func (rf *Raft) startElection() {
	rf.mu.Lock()
	rf.state = Candidate
	rf.currentTerm++
	rf.votedFor = rf.id
	savedTerm := rf.currentTerm
	rf.lastHeartbeat = time.Now()
	rf.mu.Unlock()

	fmt.Printf("\n[TIMEOUT] Starting election for Term %d\n", savedTerm)

	args := RequestVoteArgs{Term: savedTerm, CandidateID: rf.id}
	votes := 1

	for _, peer := range rf.peers {
		go func(p string) {
			client, err := rpc.Dial("tcp", "localhost:"+p)
			if err != nil {
				// Don't print this every time if isolated, but useful to know network is down
				// fmt.Printf("[NETWORK] Peer %s unreachable\n", p)
				return
			}
			defer client.Close()

			var reply RequestVoteReply
			err = client.Call("Raft.RequestVote", &args, &reply)
			if err != nil {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if rf.state != Candidate || rf.currentTerm != savedTerm {
				return
			}

			if reply.VoteGranted {
				votes++
				if votes > (len(rf.peers)+1)/2 {
					fmt.Printf(">>> *** WON ELECTION! Node %d is now LEADER for Term %d *** <<<\n", rf.id, rf.currentTerm)
					rf.state = Leader
				}
			} else if reply.Term > rf.currentTerm {
				fmt.Printf("[STATE] Stepping down to FOLLOWER. Peer %s replied with higher Term %d\n", p, reply.Term)
				rf.currentTerm = reply.Term
				rf.state = Follower
				rf.votedFor = -1
			}
		}(peer)
	}
}

func (rf *Raft) runElectionTimer() {
	for {
		time.Sleep(10 * time.Millisecond)

		rf.mu.RLock()
		if rf.state == Leader {
			rf.mu.RUnlock()
			continue
		}

		timeoutDuration := time.Duration(150+rand.Intn(50)) * time.Millisecond
		timeElapsed := time.Since(rf.lastHeartbeat)
		rf.mu.RUnlock()

		if timeElapsed > timeoutDuration {
			rf.startElection()
		}
	}
}

func (rf *Raft) runHeartbeat() {
	for {
		time.Sleep(100 * time.Millisecond)

		rf.mu.RLock()
		if rf.state != Leader {
			rf.mu.RUnlock()
			continue
		}

		term := rf.currentTerm
		rf.mu.RUnlock()

		args := AppendEntriesArgs{Term: term, LeaderID: rf.id}

		for _, peer := range rf.peers {
			go func(p string) {
				client, err := rpc.Dial("tcp", "localhost:"+p)
				if err != nil {
					return
				}
				defer client.Close()

				var reply AppendEntriesReply
				client.Call("Raft.AppendEntries", &args, &reply)
			}(peer)
		}
	}
}

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: go run main.go [myPort] [peerPort1] [peerPort2]")
		return
	}

	myPort := os.Args[1]
	peers := os.Args[2:]

	var myID int
	fmt.Sscanf(myPort, "%d", &myID)

	rf := &Raft{
		id:            myID,
		peers:         peers,
		state:         Follower,
		votedFor:      -1,
		lastHeartbeat: time.Now(),
	}

	rpc.Register(rf)
	listener, err := net.Listen("tcp", ":"+myPort)
	if err != nil {
		log.Fatal("listen error: ", err)
	}

	fmt.Printf("Node %d booting on port %s. Peers: %v\n", myID, myPort, peers)

	go func() {
		for {
			conn, _ := listener.Accept()
			go rpc.ServeConn(conn)
		}
	}()

	go rf.runElectionTimer()
	go rf.runHeartbeat()

	select {}
}
