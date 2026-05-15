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
	"raft-sim/bitcask"
	"sort"
	"strings"
	"time"
)

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return nil
	}

	rf.lastHeartbeat = time.Now()
	if args.Term > rf.currentTerm || rf.state == Candidate {
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = -1
		rf.persist()
	}

	if args.LastIncludedIndex <= rf.lastIncludedIndex {
		return nil
	}

	fmt.Printf("\n[OFFSET MATH] --- INSTALL SNAPSHOT START ---\n")
	fmt.Printf("[OFFSET MATH] Leader sent Snapshot up to Raft Index %d (Term %d)\n", args.LastIncludedIndex, args.LastIncludedTerm)

	arrayIndex := args.LastIncludedIndex - rf.lastIncludedIndex
	fmt.Printf("[OFFSET MATH] Overlap Check: Leader Index %d - My Offset %d = Physical Index %d\n", args.LastIncludedIndex, rf.lastIncludedIndex, arrayIndex)

	var newLog []LogEntry

	if arrayIndex > 0 && arrayIndex < len(rf.log) && rf.log[arrayIndex].Term == args.LastIncludedTerm {
		fmt.Printf("[OFFSET MATH] Overlap Found! Keeping trailing logs starting from Physical Index %d\n", arrayIndex+1)
		newLog = []LogEntry{{Term: args.LastIncludedTerm, Command: "SNAPSHOT_DUMMY"}}
		newLog = append(newLog, rf.log[arrayIndex+1:]...)
	} else {
		fmt.Printf("[OFFSET MATH] No valid overlap. Trashing entire physical array.\n")
		newLog = []LogEntry{{Term: args.LastIncludedTerm, Command: "SNAPSHOT_DUMMY"}}
	}

	rf.log = newLog
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm

	for k, v := range args.Data {
		rf.db.Put(k, v)
	}

	if rf.commitIndex < rf.lastIncludedIndex {
		rf.commitIndex = rf.lastIncludedIndex
	}
	if rf.lastApplied < rf.lastIncludedIndex {
		rf.lastApplied = rf.lastIncludedIndex
	}

	rf.persist()

	fmt.Printf("[SNAPSHOT INSTALL] Node %d installed Leader's Snapshot up to Index %d! Database overwritten.\n", rf.id, rf.lastIncludedIndex)
	fmt.Printf("[OFFSET MATH] --- INSTALL SNAPSHOT END ---\n\n")
	return nil
}

func (rf *Raft) TakeSnapshot(snapshotIndex int) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if snapshotIndex <= rf.lastIncludedIndex {
		return
	}

	fmt.Printf("\n[OFFSET MATH] --- TAKE SNAPSHOT START ---\n")
	fmt.Printf("[OFFSET MATH] Compacting up to Raft Index %d. Current Offset is %d\n", snapshotIndex, rf.lastIncludedIndex)

	arrayIndex := snapshotIndex - rf.lastIncludedIndex
	fmt.Printf("[OFFSET MATH] Physical array split point: %d - %d = Index %d\n", snapshotIndex, rf.lastIncludedIndex, arrayIndex)

	rf.lastIncludedTerm = rf.log[arrayIndex].Term
	rf.lastIncludedIndex = snapshotIndex

	fmt.Printf("[OFFSET MATH] Extracted Term %d from Physical Index %d to save in Dummy\n", rf.lastIncludedTerm, arrayIndex)

	newLog := []LogEntry{{Term: rf.lastIncludedTerm, Command: "SNAPSHOT_DUMMY"}}
	newLog = append(newLog, rf.log[arrayIndex+1:]...)
	rf.log = newLog

	rf.persist()

	fmt.Printf("[SNAPSHOT] Log compacted up to Index %d. Physical array shrank to %d items!\n", snapshotIndex, len(rf.log))
	fmt.Printf("[OFFSET MATH] --- TAKE SNAPSHOT END ---\n\n")
}

func (rf *Raft) persist() {
	data := struct {
		CurrentTerm       int
		VotedFor          int
		Log               []LogEntry
		LastIncludedIndex int
		LastIncludedTerm  int
	}{rf.currentTerm, rf.votedFor, rf.log, rf.lastIncludedIndex, rf.lastIncludedTerm}

	file, _ := os.Create(fmt.Sprintf("node_%d.state", rf.id))
	json.NewEncoder(file).Encode(data)
	file.Sync()
	file.Close()
}

func (rf *Raft) readPersist() {
	file, err := os.Open(fmt.Sprintf("node_%d.state", rf.id))
	if err != nil {
		fmt.Printf("[BOOT] Node %d booting with empty state (No save file found).\n", rf.id)
		return
	}
	defer file.Close()

	var data struct {
		CurrentTerm       int
		VotedFor          int
		Log               []LogEntry
		LastIncludedIndex int
		LastIncludedTerm  int
	}
	json.NewDecoder(file).Decode(&data)
	rf.currentTerm = data.CurrentTerm
	rf.votedFor = data.VotedFor
	rf.log = data.Log
	rf.lastIncludedIndex = data.LastIncludedIndex
	rf.lastIncludedTerm = data.LastIncludedTerm

	fmt.Printf("[BOOT] Node %d restored from disk -> Term: %d | VotedFor: %d | Log Array Length: %d | Ghost Index: %d\n",
		rf.id, rf.currentTerm, rf.votedFor, len(rf.log), rf.lastIncludedIndex)
}

func (rf *Raft) runStateMachine() {
	for {
		time.Sleep(10 * time.Millisecond)

		rf.mu.Lock()
		for rf.commitIndex > rf.lastApplied {
			rf.lastApplied++
			arrayIndex := rf.lastApplied - rf.lastIncludedIndex
			entry := rf.log[arrayIndex]

			cmdStr := strings.ReplaceAll(entry.Command, "=", " ")
			parts := strings.Fields(cmdStr)

			if len(parts) > 0 {
				if len(parts) == 3 && strings.ToUpper(parts[0]) == "SET" {
					key := parts[1]
					val := parts[2]
					rf.db.Put(key, val)
					fmt.Printf("[DATABASE] Node %d applied (Index %d): %s -> %s\n", rf.id, rf.lastApplied, key, val)
				} else {
					fmt.Printf("[WARNING] State Machine ignored invalid command: '%s'\n", entry.Command)
				}
			}
		}

		shouldSnapshot := len(rf.log) > 10
		snapIndex := rf.lastApplied
		rf.mu.Unlock()

		if shouldSnapshot {
			rf.TakeSnapshot(snapIndex)
		}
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

	newIndex := rf.lastIncludedIndex + len(rf.log) - 1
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

	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.Success = false
		return nil
	}

	prevArrayIndex := args.PrevLogIndex - rf.lastIncludedIndex

	if len(args.Entries) > 0 {
		fmt.Printf("[OFFSET MATH] Follower validating PrevLogIndex %d -> Translates to Physical Index %d\n", args.PrevLogIndex, prevArrayIndex)
	}

	if prevArrayIndex >= len(rf.log) {
		fmt.Printf("[REJECT] Node %d rejected Leader %d: Missing history at Index %d\n", rf.id, args.LeaderID, args.PrevLogIndex)
		reply.Success = false
		return nil
	}

	if rf.log[prevArrayIndex].Term != args.PrevLogTerm {
		fmt.Printf("[REJECT] Node %d rejected Leader %d: Term mismatch at Index %d (Expected %d, Have %d)\n",
			rf.id, args.LeaderID, args.PrevLogIndex, args.PrevLogTerm, rf.log[prevArrayIndex].Term)
		reply.Success = false
		return nil
	}

	if len(args.Entries) > 0 {
		fmt.Printf("[SYNC] Node %d successfully appending %d new entries from Leader %d\n", rf.id, len(args.Entries), args.LeaderID)
	}

	rf.log = rf.log[:prevArrayIndex+1]
	rf.log = append(rf.log, args.Entries...)
	rf.persist()

	if args.LeaderCommit > rf.commitIndex {
		lastNewIndex := rf.lastIncludedIndex + len(rf.log) - 1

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

	lastLogIndex := rf.lastIncludedIndex + len(rf.log) - 1
	lastLogTerm := rf.log[len(rf.log)-1].Term

	candidateUpToDate := args.LastLogTerm > lastLogTerm ||
		(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)

	if !candidateUpToDate {
		fmt.Printf("[VOTE] Rejected Node %d for Term %d (Candidate's log is out of date)\n", args.CandidateID, args.Term)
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
	lastIndex := rf.lastIncludedIndex + len(rf.log) - 1
	lastTerm := rf.log[len(rf.log)-1].Term
	rf.currentTerm++
	rf.votedFor = rf.id
	savedTerm := rf.currentTerm
	rf.lastHeartbeat = time.Now()
	rf.persist()
	rf.mu.Unlock()

	fmt.Printf("\n[TIMEOUT] Starting election for Term %d\n", savedTerm)

	args := RequestVoteArgs{Term: savedTerm, LastLogTerm: lastTerm, LastLogIndex: lastIndex, CandidateID: rf.id}
	votes := 1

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
				votes++
				if votes > (len(rf.peers)+1)/2 {
					fmt.Printf(">>> *** WON ELECTION! Node %d is now LEADER for Term %d *** <<<\n", rf.id, rf.currentTerm)
					rf.state = Leader
					for _, p := range rf.peers {
						rf.nextIndex[p] = rf.lastIncludedIndex + len(rf.log)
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

				if nextIdx <= rf.lastIncludedIndex {
					fmt.Printf("[NETWORK] Leader %d sending Snapshot (Index %d) to lagging Node %s\n", rf.id, rf.lastIncludedIndex, p)

					args := InstallSnapshotArgs{
						Term:              rf.currentTerm,
						LeaderID:          rf.id,
						LastIncludedIndex: rf.lastIncludedIndex,
						LastIncludedTerm:  rf.lastIncludedTerm,
						Data:              rf.db.GetAll(),
					}
					rf.mu.RUnlock()

					client, err := rpc.Dial("tcp", "localhost:"+p)
					if err != nil {
						return
					}
					defer client.Close()

					var reply InstallSnapshotReply
					client.Call("Raft.InstallSnapshot", &args, &reply)

					rf.mu.Lock()
					defer rf.mu.Unlock()

					if rf.state != Leader || rf.currentTerm != args.Term {
						return
					}
					if reply.Term > rf.currentTerm {
						rf.currentTerm = reply.Term
						rf.state = Follower
						rf.votedFor = -1
						rf.persist()
						return
					}

					rf.matchIndex[p] = args.LastIncludedIndex
					rf.nextIndex[p] = args.LastIncludedIndex + 1
					return
				}

				prevLogIndex := nextIdx - 1
				prevArrayIndex := prevLogIndex - rf.lastIncludedIndex
				prevLogTerm := rf.log[prevArrayIndex].Term

				arrayOffset := nextIdx - rf.lastIncludedIndex
				entries := make([]LogEntry, len(rf.log)-arrayOffset)
				copy(entries, rf.log[arrayOffset:])

				// if len(entries) > 0 {
				// 	fmt.Printf("[NETWORK] Leader %d sending %d new entries to Node %s (NextIndex: %d)\n", rf.id, len(entries), p, nextIdx)
				// }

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
					matchIndices = append(matchIndices, rf.lastIncludedIndex+len(rf.log)-1)

					for _, peerID := range rf.peers {
						matchIndices = append(matchIndices, rf.matchIndex[peerID])
					}

					sort.Ints(matchIndices)

					majorityIndex := matchIndices[len(matchIndices)/2]

					if majorityIndex > rf.commitIndex && rf.log[majorityIndex-rf.lastIncludedIndex].Term == rf.currentTerm {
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
		fmt.Println("Usage: go run main.go types.go [myPort] [peerPort1] [peerPort2]")
		return
	}

	myPort := os.Args[1]
	peers := os.Args[2:]

	var myID int
	fmt.Sscanf(myPort, "%d", &myID)

	dbPath := fmt.Sprintf("node_%d.bitcask", myID)
	storageEngine, err := bitcask.Open(dbPath)
	if err != nil {
		log.Fatal("listen error: ", err)
	}

	rf := &Raft{
		id:            myID,
		peers:         peers,
		state:         Follower,
		votedFor:      -1,
		lastHeartbeat: time.Now(),
		log:           []LogEntry{{Term: 0, Command: "DUMMY"}},
		db:            storageEngine,
		nextIndex:     make(map[string]int),
		matchIndex:    make(map[string]int),
	}

	rpc.Register(rf)
	listener, err := net.Listen("tcp", ":"+myPort)
	if err != nil {
		log.Fatal("listen error: ", err)
	}

	fmt.Printf("=== Node %d Booting on port %s | Peers: %v ===\n", myID, myPort, peers)

	rf.readPersist()
	rf.lastApplied = rf.lastIncludedIndex

	go func() {
		for {
			conn, _ := listener.Accept()
			go rpc.ServeConn(conn)
		}
	}()

	go rf.runElectionTimer()
	go rf.runHeartbeat()
	go rf.runStateMachine()

	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		text := scanner.Text()

		switch text {
		case "LOG":
			rf.mu.RLock()
			fmt.Printf("\n--- NODE %d LOG (Physical Length: %d, Offset: %d) ---\n", rf.id, len(rf.log), rf.lastIncludedIndex)
			for i, entry := range rf.log {
				actualRaftIndex := i + rf.lastIncludedIndex
				fmt.Printf("Go Index %d -> Raft Index %d: Term %d | Command: %s\n", i, actualRaftIndex, entry.Term, entry.Command)
			}
			fmt.Printf("-------------------\n\n")
			rf.mu.RUnlock()
		case "DB":
			fmt.Printf("\n--- NODE %d BITCASK DATABASE ---\n", rf.id)
			data := rf.db.GetAll()
			for k, v := range data {
				fmt.Printf("Key: %s | Value: %s\n", k, v)
			}
			info, _ := os.Stat(fmt.Sprintf("node_%d.bitcask", rf.id))
			fmt.Printf("\nDisk Usage: %d bytes\n", info.Size())
			fmt.Printf("--------------------------------\n\n")
		default:
			rf.SubmitCommand(text)
		}
	}
}
