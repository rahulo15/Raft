package main

import (
	"bufio"
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/rpc"
	"os"
	"strings"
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

type AppendEntriesArgs struct {
	Term     int
	LeaderID int

	// The Raft Consistency Check variables
	PrevLogIndex int
	PrevLogTerm  int

	Entries      []LogEntry // The actual data being sent
	LeaderCommit int        // What index the leader has safely committed
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

type Raft struct {
	mu sync.RWMutex

	id    int
	peers []string

	// Persistent state (Must survive crashes)
	currentTerm int
	votedFor    int
	log         []LogEntry // NEW: The actual database array

	// Volatile state (Rebuilt on boot)
	state         State
	lastHeartbeat time.Time

	commitIndex int // NEW: Highest log entry known to be safely stored on a majority
	lastApplied int // NEW: Highest log entry actually applied to our user app

	kvStore map[string]string
}

type LogEntry struct {
	Term    int
	Command string
}

func (rf *Raft) runStateMachine() {
	for {
		time.Sleep(10 * time.Millisecond)

		rf.mu.Lock()
		for rf.commitIndex > rf.lastApplied {
			rf.lastApplied++
			entry := rf.log[rf.lastApplied]

			// Parse the command
			cmdStr := strings.ReplaceAll(entry.Command, "=", " ")
			parts := strings.Fields(cmdStr)

			if len(parts) > 0 {
				// Make it case-insensitive (accepts "SET" or "set")
				if len(parts) == 3 && strings.ToUpper(parts[0]) == "SET" {
					key := parts[1]
					val := parts[2]
					rf.kvStore[key] = val
					fmt.Printf("\n[DATABASE] Node %d officially applied %s -> %s to State Machine!\n", rf.id, key, val)
				} else {
					// NEW: Tell us if the parser rejected the command!
					fmt.Printf("\n[WARNING] State Machine ignored invalid command: '%s'\n", entry.Command)
				}
			}
		}
		rf.mu.Unlock()
	}
}

// SubmitCommand is how the outside world talks to our database.
func (rf *Raft) SubmitCommand(command string) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 1. Only the Leader is allowed to accept new data
	if rf.state != Leader {
		// In a real system, we would reply: "I'm not the leader, go talk to Node X"
		return
	}

	// 2. Wrap the command in a LogEntry with the current term
	entry := LogEntry{
		Term:    rf.currentTerm,
		Command: command,
	}

	// 3. Append it to our own local log
	rf.log = append(rf.log, entry)

	newIndex := len(rf.log) - 1
	fmt.Printf("\n[CLIENT] Received Command: '%s'. Appended to Leader's Log at Index %d\n", command, newIndex)

	// Note: We don't send it to followers immediately!
	// We just let the background heartbeat loop pick it up naturally.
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

	if args.PrevLogIndex >= len(rf.log) {
		// "I am missing data. Go back and send me older entries!"
		reply.Success = false
		return nil
	}

	if rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		// "We have a conflict! My data here is corrupted/uncommitted."
		reply.Success = false
		return nil
	}

	rf.log = rf.log[:args.PrevLogIndex+1]
	rf.log = append(rf.log, args.Entries...)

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

		timeoutDuration := time.Duration(200+rand.Intn(50)) * time.Millisecond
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

		term := rf.currentTerm
		leaderID := rf.id
		leaderCommit := rf.commitIndex

		prevLogIndex := 0
		prevLogTerm := rf.log[0].Term

		entries := make([]LogEntry, len(rf.log)-1)
		copy(entries, rf.log[1:])
		lastNewIndex := len(rf.log) - 1
		rf.mu.RUnlock()

		args := AppendEntriesArgs{
			Term:         term,
			LeaderID:     leaderID,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			Entries:      entries,
			LeaderCommit: leaderCommit,
		}

		successCount := 1

		for _, peer := range rf.peers {
			go func(p string) {
				client, err := rpc.Dial("tcp", "localhost:"+p)
				if err != nil {
					return
				}
				defer client.Close()

				var reply AppendEntriesReply
				client.Call("Raft.AppendEntries", &args, &reply)

				rf.mu.Lock()
				defer rf.mu.Unlock()

				if rf.state != Leader {
					return
				}

				if reply.Success {
					successCount++
					if successCount > (len(rf.peers)+1)/2 {
						if lastNewIndex > rf.commitIndex {
							rf.commitIndex = lastNewIndex
							fmt.Printf("\n[LEADER COMMIT] Majority reached! Leader advancing CommitIndex to %d\n", rf.commitIndex)
						}
					}
				} else if reply.Term > rf.currentTerm {
					rf.currentTerm = reply.Term
					rf.state = Follower
					rf.votedFor = -1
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
	go rf.runStateMachine()

	// Add this import to the top of your file if it isn't there: "bufio"

	// --- NEW: INTERACTIVE TERMINAL ---
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		text := scanner.Text()

		// If you type "log", print the current state of the database!
		if text == "log" {
			rf.mu.RLock()
			fmt.Printf("\n--- NODE %d LOG ---\n", rf.id)
			for i, entry := range rf.log {
				fmt.Printf("Index %d: Term %d | Command: %s\n", i, entry.Term, entry.Command)
			}
			fmt.Printf("-------------------\n\n")
			rf.mu.RUnlock()
		} else if text == "db" {
			rf.mu.RLock()
			fmt.Printf("\n--- NODE %d DATABASE ---\n", rf.id)
			for k, v := range rf.kvStore {
				fmt.Printf("Key: %s | Value: %s\n", k, v)
			}
			fmt.Printf("------------------------\n\n")
			rf.mu.RUnlock()
		} else {
			// Otherwise, treat it as a database command
			rf.SubmitCommand(text)
		}
	}
}
