package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	_ "net/http/pprof"
	"net/rpc"
	"os"
	"raft-sim/bitcask"
	"sort"
	"strings"
	"sync"
	"time"
)

func initLogger() *slog.Logger {
	handler := slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	})

	logger := slog.New(handler)
	slog.SetDefault(logger)

	return logger
}

func (rf *Raft) ShutdownRemote(args *struct{}, reply *struct{}) error {
	rf.logger.Warn("Received cluster shutdown signal. Terminating...")

	go func() {
		time.Sleep(100 * time.Millisecond)
		rf.cancel()
		rf.db.Close()
		os.Exit(0)
	}()

	return nil
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return nil
	}

	select {
	case rf.heartbeatCh <- struct{}{}:
	default:
	}
	if args.Term > rf.currentTerm || rf.state == Candidate {
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = -1
		rf.persist()
	}

	if args.LastIncludedIndex <= rf.lastIncludedIndex {
		return nil
	}

	rf.logger.Debug("Install snapshot start",
		"leader_index", args.LastIncludedIndex,
		"leader_term", args.LastIncludedTerm)

	arrayIndex := args.LastIncludedIndex - rf.lastIncludedIndex

	rf.logger.Debug("Overlap check",
		"leader_index", args.LastIncludedIndex,
		"my_offset", rf.lastIncludedIndex,
		"physical_index", arrayIndex)

	var newLog []LogEntry

	if arrayIndex > 0 && arrayIndex < len(rf.log) && rf.log[arrayIndex].Term == args.LastIncludedTerm {
		rf.logger.Debug("Overlap found, keeping trailing logs", "starting_physical_index", arrayIndex+1)
		newLog = []LogEntry{{Term: args.LastIncludedTerm, Command: "SNAPSHOT_DUMMY"}}
		newLog = append(newLog, rf.log[arrayIndex+1:]...)
	} else {
		rf.logger.Debug("No valid overlap, trashing entire physical array")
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

	rf.logger.Info("Installed Leader Snapshot", "last_included_index", rf.lastIncludedIndex)
	return nil
}

func (rf *Raft) TakeSnapshot(snapshotIndex int) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if snapshotIndex <= rf.lastIncludedIndex {
		return
	}

	rf.logger.Debug("Take snapshot start",
		"snapshot_index", snapshotIndex,
		"current_offset", rf.lastIncludedIndex)

	arrayIndex := snapshotIndex - rf.lastIncludedIndex

	rf.logger.Debug("Physical array split point calculated",
		"physical_index", arrayIndex)

	rf.lastIncludedTerm = rf.log[arrayIndex].Term
	rf.lastIncludedIndex = snapshotIndex

	rf.logger.Debug("Extracted term for dummy entry",
		"term", rf.lastIncludedTerm,
		"physical_index", arrayIndex)

	newLog := []LogEntry{{Term: rf.lastIncludedTerm, Command: "SNAPSHOT_DUMMY"}}
	newLog = append(newLog, rf.log[arrayIndex+1:]...)
	rf.log = newLog

	rf.persist()

	rf.logger.Info("Log compacted",
		"snapshot_index", snapshotIndex,
		"new_array_length", len(rf.log))
}

func (rf *Raft) persist() {
	data := struct {
		CurrentTerm       int
		VotedFor          int
		Log               []LogEntry
		LastIncludedIndex int
		LastIncludedTerm  int
	}{rf.currentTerm, rf.votedFor, rf.log, rf.lastIncludedIndex, rf.lastIncludedTerm}

	file, err := os.Create(fmt.Sprintf("node_%d.state", rf.id))
	if err != nil {
		rf.logger.Error("CRITICAL: failed to persist state", "error", err)
		return
	}
	json.NewEncoder(file).Encode(data)
	file.Sync()
	file.Close()
}

func (rf *Raft) readPersist() {
	file, err := os.Open(fmt.Sprintf("node_%d.state", rf.id))
	if err != nil {
		rf.logger.Info("Booting with empty state (No save file found)")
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

	if len(rf.log) == 0 {
		rf.log = []LogEntry{{Term: rf.lastIncludedTerm, Command: "SNAPSHOT_DUMMY"}}
	}

	rf.logger.Info("Restored state from disk",
		"term", rf.currentTerm,
		"voted_for", rf.votedFor,
		"log_length", len(rf.log),
		"ghost_index", rf.lastIncludedIndex)
}

func (rf *Raft) runStateMachine(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	for {
		select {
		case <-ctx.Done():
			rf.logger.Info("Shutting down state machine goroutine")
			return

		case <-rf.applyCh:
			// We received a signal that commitIndex might have advanced!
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
						rf.db.Put("__raft_last_applied__", fmt.Sprintf("%d", rf.lastApplied))
						rf.logger.Info("Database applied",
							"index", rf.lastApplied,
							"key", key,
							"value", val)
					} else {
						rf.logger.Warn("State Machine ignored invalid command", "command", entry.Command)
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
	rf.logger.Info("Received Client Command",
		"command", command,
		"appended_index", newIndex)
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return nil
	}

	select {
	case rf.heartbeatCh <- struct{}{}:
	default:
	}

	if args.Term > rf.currentTerm || rf.state == Candidate {
		rf.logger.Info("Stepping down to FOLLOWER",
			"reason", "recognized_leader",
			"leader_id", args.LeaderID,
			"term", args.Term)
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
		rf.logger.Debug("Validating PrevLogIndex",
			"prev_log_index", args.PrevLogIndex,
			"physical_index", prevArrayIndex)
	}

	if prevArrayIndex >= len(rf.log) {
		rf.logger.Warn("Rejected AppendEntries",
			"reason", "missing_history",
			"leader_id", args.LeaderID,
			"prev_log_index", args.PrevLogIndex)
		reply.Success = false
		return nil
	}

	if rf.log[prevArrayIndex].Term != args.PrevLogTerm {
		rf.logger.Warn("Rejected AppendEntries",
			"reason", "term_mismatch",
			"leader_id", args.LeaderID,
			"index", args.PrevLogIndex,
			"expected_term", args.PrevLogTerm,
			"actual_term", rf.log[prevArrayIndex].Term)
		reply.Success = false
		return nil
	}

	if len(args.Entries) > 0 {
		rf.logger.Debug("Appending new entries",
			"count", len(args.Entries),
			"leader_id", args.LeaderID)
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

		select {
		case rf.applyCh <- struct{}{}:
		default:
		}

		rf.logger.Debug("Updated CommitIndex", "commit_index", rf.commitIndex)
	}
	reply.Success = true
	return nil
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		rf.logger.Info("Rejected Vote",
			"candidate_id", args.CandidateID,
			"candidate_term", args.Term,
			"reason", "my_term_higher")
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return nil
	}

	if args.Term > rf.currentTerm {
		rf.logger.Info("Stepping down to FOLLOWER",
			"reason", "newer_term_seen",
			"candidate_id", args.CandidateID,
			"new_term", args.Term)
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
		rf.logger.Info("Rejected Vote",
			"candidate_id", args.CandidateID,
			"reason", "log_out_of_date")
		reply.VoteGranted = false
		return nil
	}

	reply.Term = rf.currentTerm

	if rf.votedFor == -1 || rf.votedFor == args.CandidateID {
		rf.votedFor = args.CandidateID
		select {
		case rf.heartbeatCh <- struct{}{}:
		default:
		}
		reply.VoteGranted = true
		rf.persist()
		rf.logger.Info("Granted Vote", "candidate_id", args.CandidateID, "term", args.Term)
	} else {
		rf.logger.Info("Rejected Vote",
			"candidate_id", args.CandidateID,
			"reason", "already_voted",
			"voted_for", rf.votedFor)
		reply.VoteGranted = false
	}
	return nil
}

func (rf *Raft) startElection(ctx context.Context, wg *sync.WaitGroup) {
	rf.mu.Lock()
	rf.state = Candidate
	lastIndex := rf.lastIncludedIndex + len(rf.log) - 1
	lastTerm := rf.log[len(rf.log)-1].Term
	rf.currentTerm++
	rf.votedFor = rf.id
	savedTerm := rf.currentTerm
	rf.persist()
	rf.mu.Unlock()

	rf.logger.Info("Starting Election", "term", savedTerm)

	args := RequestVoteArgs{Term: savedTerm, LastLogTerm: lastTerm, LastLogIndex: lastIndex, CandidateID: rf.id}
	votes := 1

	for _, peer := range rf.peers {
		wg.Add(1)
		go func(p string) {
			defer wg.Done()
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
					rf.logger.Info("WON ELECTION! Now LEADER", "term", rf.currentTerm)
					rf.state = Leader
					for _, p := range rf.peers {
						rf.nextIndex[p] = rf.lastIncludedIndex + len(rf.log)
						rf.matchIndex[p] = 0
					}
					wg.Add(1)
					go rf.broadcastHeartbeats(ctx, wg)
				}
			} else if reply.Term > rf.currentTerm {
				rf.logger.Info("Stepping down to FOLLOWER",
					"reason", "peer_higher_term",
					"peer", p,
					"peer_term", reply.Term)
				rf.currentTerm = reply.Term
				rf.state = Follower
				rf.votedFor = -1
				rf.persist()
			}
		}(peer)
	}
}

func (rf *Raft) randomTimeout() time.Duration {
	return time.Duration(300+rand.Intn(200)) * time.Millisecond
}

func (rf *Raft) runElectionTimer(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	timer := time.NewTimer(rf.randomTimeout())
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case <-rf.heartbeatCh:
			// SIGNAL 2: Heartbeat Received
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(rf.randomTimeout())

		case <-timer.C:
			// SIGNAL 3: Timeout Reached
			rf.mu.RLock()
			isLeader := rf.state == Leader
			rf.mu.RUnlock()

			if !isLeader {
				rf.startElection(ctx, wg)
			}

			timer.Reset(rf.randomTimeout())
		}
	}
}

func (rf *Raft) runHeartbeat(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	ticker := time.NewTicker(150 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			rf.logger.Info("Shutting down heartbeat goroutine")
			return
		case <-ticker.C:
			wg.Add(1)
			rf.broadcastHeartbeats(ctx, wg)
		}
	}
}

func (rf *Raft) broadcastHeartbeats(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	rf.mu.RLock()
	if rf.state != Leader {
		rf.mu.RUnlock()
		return
	}
	rf.mu.RUnlock()

	for _, peer := range rf.peers {
		wg.Add(1)
		go func(p string) {
			defer wg.Done()
			rf.mu.RLock()
			if rf.state != Leader {
				rf.mu.RUnlock()
				return
			}

			nextIdx := rf.nextIndex[p]

			if nextIdx <= rf.lastIncludedIndex {
				rf.logger.Info("Sending Snapshot", "target_peer", p, "snapshot_index", rf.lastIncludedIndex)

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
				call := client.Go("Raft.InstallSnapshot", &args, &reply, nil)

				select {
				case <-ctx.Done():
					return
				case <-time.After(500 * time.Millisecond):
					rf.logger.Warn("InstallSnapshot RPC timeout", "peer", p)
					return
				case <-call.Done:
					rf.mu.Lock()
					defer rf.mu.Unlock()

					if call.Error != nil || rf.state != Leader || rf.currentTerm != args.Term {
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
					rf.logger.Info("Snapshot accepted by peer", "peer", p, "new_match_index", rf.matchIndex[p])
					return
				}
			}

			prevLogIndex := nextIdx - 1
			prevArrayIndex := prevLogIndex - rf.lastIncludedIndex
			prevLogTerm := rf.log[prevArrayIndex].Term

			arrayOffset := nextIdx - rf.lastIncludedIndex
			entries := make([]LogEntry, len(rf.log)-arrayOffset)
			copy(entries, rf.log[arrayOffset:])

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
			call := client.Go("Raft.AppendEntries", &args, &reply, nil)

			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
				// The peer took too long to respond. Abandon to prevent goroutine leaks.
				rf.logger.Debug("RPC timeout", "peer", p)
				return
			case <-call.Done:
				// The RPC finished!
				if call.Error != nil {
					return
				}

				// Safely process the reply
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

						select {
						case rf.applyCh <- struct{}{}:
						default:
						}

						rf.logger.Info("Majority reached, advancing CommitIndex", "commit_index", rf.commitIndex)
					}
				} else if reply.Term > rf.currentTerm {
					rf.currentTerm = reply.Term
					rf.state = Follower
					rf.votedFor = -1
					rf.persist()
				} else {
					rf.nextIndex[p]--
					rf.logger.Debug("Backing up nextIndex", "peer", p, "new_next_index", rf.nextIndex[p])
				}
			}
		}(peer)
	}
}

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: go run main.go types.go [myPort] [peerPort1] [peerPort2]")
		return
	}

	var wg sync.WaitGroup

	myPort := os.Args[1]
	peers := os.Args[2:]

	var myID int
	fmt.Sscanf(myPort, "%d", &myID)

	initLogger()
	nodeLogger := slog.Default().With(
		"node_id", myID,
		"component", "raft",
	)
	bitcaskLogger := slog.Default().With(
		"node_id", myID,
		"component", "bitcask",
	)
	dbPath := fmt.Sprintf("node_%d.bitcask", myID)
	storageEngine, err := bitcask.Open(dbPath, bitcaskLogger)
	if err != nil {
		log.Fatal("listen error: ", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	rf := &Raft{
		id:          myID,
		peers:       peers,
		state:       Follower,
		votedFor:    -1,
		log:         []LogEntry{{Term: 0, Command: "DUMMY"}},
		db:          storageEngine,
		nextIndex:   make(map[string]int),
		matchIndex:  make(map[string]int),
		logger:      nodeLogger,
		cancel:      cancel,
		heartbeatCh: make(chan struct{}, 1),
		applyCh:     make(chan struct{}, 1),
	}

	rpc.Register(rf)
	listener, err := net.Listen("tcp", ":"+myPort)
	if err != nil {
		rf.logger.Error("listen error:", "error", err)
	}

	rf.logger.Info("Node Booting", "port", myPort, "peers", peers)

	rf.readPersist()
	savedIndexStr, err := rf.db.Get("__raft_last_applied__")
	if err == nil {
		var dbLastApplied int
		fmt.Sscanf(savedIndexStr, "%d", &dbLastApplied)

		rf.lastApplied = dbLastApplied
		rf.commitIndex = dbLastApplied
		rf.logger.Info("Fast-forwarded Raft state to match Bitcask", "last_applied", rf.lastApplied)
	} else {
		rf.lastApplied = rf.lastIncludedIndex
		rf.commitIndex = rf.lastIncludedIndex
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				rf.logger.Info("RPC listener closed")
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				rpc.ServeConn(conn)
			}()
		}
	}()

	pprofPort := 6060 + myID
	go func() {
		rf.logger.Info("Starting pprof server", "port", pprofPort)
		http.ListenAndServe(fmt.Sprintf(":%d", pprofPort), nil)
	}()

	wg.Add(1)
	go rf.runElectionTimer(ctx, &wg)
	wg.Add(1)
	go rf.runHeartbeat(ctx, &wg)
	wg.Add(1)
	go rf.runStateMachine(ctx, &wg)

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
		case "CANCEL":
			rf.logger.Info("Broadcasting shutdown signal to cluster...")
			for _, peer := range rf.peers {
				client, err := rpc.Dial("tcp", "localhost:"+peer)
				if err == nil {
					client.Go("Raft.ShutdownRemote", &struct{}{}, &struct{}{}, nil)
				}
			}
			time.Sleep(100 * time.Millisecond)
			rf.logger.Info("Shutting down local node")
			rf.cancel()
			listener.Close()
			rf.db.Close()
			wg.Wait()
			os.Exit(0)
		default:
			rf.SubmitCommand(text)
		}
	}
}
