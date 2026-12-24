// Package cluster connects raidkv to hashicorp/raft: it starts a raft node on
// top of the FSM and turns puts and deletes into log entries.
package cluster

import (
	"errors"
	"math"
	"time"

	"github.com/hashicorp/raft"
)

const (
	// A follower that hears nothing for 1x to 2x this long starts an election.
	heartbeatTimeout = 500 * time.Millisecond
	electionTimeout  = 500 * time.Millisecond
	// A leader that cannot reach a majority for this long steps down. Shorter
	// than heartbeatTimeout, so it usually stops before a new one is elected.
	leaderLeaseTimeout = 250 * time.Millisecond
)

// Config describes one node.
type Config struct {
	// ID names the node. It must stay the same for the life of the data dir.
	ID string
	// RaftAddr is where raft listens and how other nodes reach it, so it
	// needs a real IP, not 0.0.0.0.
	RaftAddr string
	// Dir holds raft.db and snapshots/. It must exist.
	Dir string
}

func (c Config) validate() error {
	switch {
	case c.ID == "":
		return errors.New("cluster: node id is empty")
	case c.RaftAddr == "":
		return errors.New("cluster: raft address is empty")
	case c.Dir == "":
		return errors.New("cluster: data dir is empty")
	}

	return nil
}

// raftConfig is raft's default config with this node's id and our timeouts.
func (c Config) raftConfig() *raft.Config {
	config := raft.DefaultConfig()

	config.LocalID = raft.ServerID(c.ID)
	config.HeartbeatTimeout = heartbeatTimeout
	config.ElectionTimeout = electionTimeout
	config.LeaderLeaseTimeout = leaderLeaseTimeout
	config.LogLevel = "INFO"

	// The FSM cannot take snapshots yet, so never ask for one. The log only
	// grows until then.
	config.SnapshotThreshold = math.MaxUint64

	return config
}
