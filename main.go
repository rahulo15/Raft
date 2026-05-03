package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/rpc"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type State int

const (
	Follower State = iota
	Candidate
	Leader
)

type RequestVoteArgs struct {
	Term        int
	CandidateID int

	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term     int
	LeaderID int

	PrevLogIndex int
	PrevLogTerm  int

	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

type Raft struct {
	mu sync.RWMutex

	id    int
	peers []string

	currentTerm int
	votedFor    int
	log         []LogEntry

	state         State
	lastHeartbeat time.Time

	commitIndex int
	lastApplied int

	kvStore map[string]string

	nextIndex  map[string]int
	matchIndex map[string]int
}

type LogEntry struct {
	Term    int
	Command string
}

func (rf *Raft) persist() {
	data := struct {
		CurrentTerm int
		VotedFor    int
		Log         []LogEntry
	}{rf.currentTerm, rf.votedFor, rf.log}

	file, _ := os.Create(fmt.Sprintf("node_%d.state", rf.id))
	json.NewEncoder(file).Encode(data)
	file.Sync()
	file.Close()
}

func (rf *Raft) readPersist() {
	file, err := os.Open(fmt.Sprintf("node_%d.state", rf.id))
	if err != nil {
		return
	}
	defer file.Close()

	var data struct {
		CurrentTerm int
		VotedFor    int
		Log         []LogEntry
	}
	json.NewDecoder(file).Decode(&data)
	rf.currentTerm = data.CurrentTerm
	rf.votedFor = data.VotedFor
	rf.log = data.Log
}

func (rf *Raft) runStateMachine() {
	for {
		time.Sleep(10 * time.Millisecond)

		rf.mu.Lock()
		for rf.commitIndex > rf.lastApplied {
			rf.lastApplied++
			entry := rf.log[rf.lastApplied]

			cmdStr := strings.ReplaceAll(entry.Command, "=", " ")
			parts := strings.Fields(cmdStr)

			if len(parts) > 0 {
				if len(parts) == 3 && strings.ToUpper(parts[0]) == "SET" {
					key := parts[1]
					val := parts[2]
					rf.kvStore[key] = val
					fmt.Printf("\n[DATABASE] Node %d officially applied %s -> %s to State Machine!\n", rf.id, key, val)
				} else {
					fmt.Printf("\n[WARNING] State Machine ignored invalid command: '%s'\n", entry.Command)
				}
			}
		}
		rf.mu.Unlock()
	}
}

func (rf *Raft) SubmitCommand(command string) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.state != Leader {
		return
	}

	entry := LogEntry{
		Term:    rf.currentTerm,
		Command: command,
	}

	rf.log = append(rf.log, entry)
	rf.persist()

	newIndex := len(rf.log) - 1
	fmt.Printf("\n[CLIENT] Received Command: '%s'. Appended to Leader's Log at Index %d\n", command, newIndex)
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return nil
	}

	rf.lastHeartbeat = time.Now()

	if args.Term > rf.currentTerm || rf.state == Candidate {
		fmt.Printf("[STATE] Stepping down to FOLLOWER. Recognized Node %d as Leader for Term %d\n", args.LeaderID, args.Term)
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = -1
		rf.persist()
	}

	reply.Term = rf.currentTerm

	if args.PrevLogIndex >= len(rf.log) {
		reply.Success = false
		return nil
	}

	if rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.Success = false
		return nil
	}

	rf.log = rf.log[:args.PrevLogIndex+1]
	rf.log = append(rf.log, args.Entries...)
	rf.persist()

	if args.LeaderCommit > rf.commitIndex {
		lastNewIndex := len(rf.log) - 1

		if args.LeaderCommit < lastNewIndex {
			rf.commitIndex = args.LeaderCommit
		} else {
			rf.commitIndex = lastNewIndex
		}

		fmt.Printf("[COMMIT] Node %d updated CommitIndex to %d\n", rf.id, rf.commitIndex)
	}
	reply.Success = true
	return nil
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		fmt.Printf("[VOTE] Rejected Node %d for Term %d (My Term is higher: %d)\n", args.CandidateID, args.Term, rf.currentTerm)
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return nil
	}

	if args.Term > rf.currentTerm {
		fmt.Printf("[STATE] Stepping down to FOLLOWER. Node %d initiated newer Term %d\n", args.CandidateID, args.Term)
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = -1
		rf.persist()
	}

	lastLogIndex := len(rf.log) - 1
	lastLogTerm := rf.log[lastLogIndex].Term

	candidateUpToDate := args.LastLogTerm > lastLogTerm ||
		(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)

	if !candidateUpToDate {
		reply.VoteGranted = false
		return nil
	}

	reply.Term = rf.currentTerm

	if rf.votedFor == -1 || rf.votedFor == args.CandidateID {
		rf.votedFor = args.CandidateID
		rf.lastHeartbeat = time.Now()
		reply.VoteGranted = true
		rf.persist()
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
	lastIndex := len(rf.log) - 1
	lastTerm := rf.log[lastIndex].Term
	rf.currentTerm++
	rf.votedFor = rf.id
	savedTerm := rf.currentTerm
	rf.lastHeartbeat = time.Now()
	rf.persist()
	rf.mu.Unlock()

	fmt.Printf("\n[TIMEOUT] Starting election for Term %d\n", savedTerm)

	args := RequestVoteArgs{Term: savedTerm, LastLogTerm: lastTerm, LastLogIndex: lastIndex, CandidateID: rf.id}
	var votes int64 = 1

	for _, peer := range rf.peers {
		go func(p string) {
			client, err := rpc.Dial("tcp", "localhost:"+p)
			if err != nil {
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
				atomic.AddInt64(&votes, 1)
				if atomic.LoadInt64(&votes) > int64(len(rf.peers)+1)/2 {
					fmt.Printf(">>> *** WON ELECTION! Node %d is now LEADER for Term %d *** <<<\n", rf.id, rf.currentTerm)
					rf.state = Leader
					lastLogIndex := len(rf.log) - 1
					for _, p := range rf.peers {
						rf.nextIndex[p] = lastLogIndex + 1
						rf.matchIndex[p] = 0
					}
				}
			} else if reply.Term > rf.currentTerm {
				fmt.Printf("[STATE] Stepping down to FOLLOWER. Peer %s replied with higher Term %d\n", p, reply.Term)
				rf.currentTerm = reply.Term
				rf.state = Follower
				rf.votedFor = -1
				rf.persist()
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

		timeoutDuration := time.Duration(300+rand.Intn(200)) * time.Millisecond
		timeElapsed := time.Since(rf.lastHeartbeat)
		rf.mu.RUnlock()

		if timeElapsed > timeoutDuration {
			rf.startElection()
		}
	}
}

func (rf *Raft) runHeartbeat() {
	for {
		time.Sleep(150 * time.Millisecond)

		rf.mu.RLock()
		if rf.state != Leader {
			rf.mu.RUnlock()
			continue
		}
		rf.mu.RUnlock()

		for _, peer := range rf.peers {
			go func(p string) {
				rf.mu.RLock()
				if rf.state != Leader {
					rf.mu.RUnlock()
					return
				}

				nextIdx := rf.nextIndex[p]
				if nextIdx <= 0 {
					nextIdx = 1
				}

				prevLogIndex := nextIdx - 1
				prevLogTerm := rf.log[prevLogIndex].Term

				entries := make([]LogEntry, len(rf.log)-nextIdx)
				copy(entries, rf.log[nextIdx:])

				args := AppendEntriesArgs{
					Term:         rf.currentTerm,
					LeaderID:     rf.id,
					PrevLogIndex: prevLogIndex,
					PrevLogTerm:  prevLogTerm,
					Entries:      entries,
					LeaderCommit: rf.commitIndex,
				}
				rf.mu.RUnlock()

				client, err := rpc.Dial("tcp", "localhost:"+p)
				if err != nil {
					return
				}
				defer client.Close()

				var reply AppendEntriesReply
				client.Call("Raft.AppendEntries", &args, &reply)

				rf.mu.Lock()
				defer rf.mu.Unlock()

				if rf.state != Leader || rf.currentTerm != args.Term {
					return
				}

				if reply.Success {
					rf.matchIndex[p] = args.PrevLogIndex + len(args.Entries)
					rf.nextIndex[p] = rf.matchIndex[p] + 1

					matchIndices := make([]int, 0, len(rf.peers)+1)
					matchIndices = append(matchIndices, len(rf.log)-1)

					for _, peerID := range rf.peers {
						matchIndices = append(matchIndices, rf.matchIndex[peerID])
					}

					sort.Ints(matchIndices)

					majorityIndex := matchIndices[len(matchIndices)/2]

					if majorityIndex > rf.commitIndex && rf.log[majorityIndex].Term == rf.currentTerm {
						rf.commitIndex = majorityIndex
						fmt.Printf("\n[LEADER COMMIT] Majority reached! Advancing CommitIndex to %d\n", rf.commitIndex)
					}
				} else if reply.Term > rf.currentTerm {
					rf.currentTerm = reply.Term
					rf.state = Follower
					rf.votedFor = -1
					rf.persist()
				} else {
					rf.nextIndex[p]--
					fmt.Printf("[SYNC] Backing up nextIndex for Node %s to %d\n", p, rf.nextIndex[p])
				}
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
		log:           []LogEntry{{Term: 0, Command: "DUMMY"}},
		kvStore:       make(map[string]string),
		nextIndex:     make(map[string]int),
		matchIndex:    make(map[string]int),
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

	rf.readPersist()

	go rf.runElectionTimer()
	go rf.runHeartbeat()
	go rf.runStateMachine()

	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		text := scanner.Text()

		switch text {
		case "LOG":
			rf.mu.RLock()
			fmt.Printf("\n--- NODE %d LOG ---\n", rf.id)
			for i, entry := range rf.log {
				fmt.Printf("Index %d: Term %d | Command: %s\n", i, entry.Term, entry.Command)
			}
			fmt.Printf("-------------------\n\n")
			rf.mu.RUnlock()
		case "DB":
			rf.mu.RLock()
			fmt.Printf("\n--- NODE %d DATABASE ---\n", rf.id)
			for k, v := range rf.kvStore {
				fmt.Printf("Key: %s | Value: %s\n", k, v)
			}
			fmt.Printf("------------------------\n\n")
			rf.mu.RUnlock()
		default:
			rf.SubmitCommand(text)
		}
	}
}
