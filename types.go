package main

import (
	"context"
	"log/slog"
	"raft-sim/bitcask"
	"sync"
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

type LogEntry struct {
	Term    int
	Command string
}

type Raft struct {
	mu sync.RWMutex

	id    int
	peers []string

	currentTerm int
	votedFor    int
	log         []LogEntry

	state State

	commitIndex int
	lastApplied int

	db *bitcask.DB

	nextIndex  map[string]int
	matchIndex map[string]int

	lastIncludedIndex int
	lastIncludedTerm  int

	logger *slog.Logger

	heartbeatCh chan struct{}
	applyCh     chan struct{}

	cancel context.CancelFunc
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              map[string]string
}

type InstallSnapshotReply struct {
	Term int
}
