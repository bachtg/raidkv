package cluster

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"

	"github.com/bachtg/raidkv/internal/engine"
	"github.com/bachtg/raidkv/internal/fsm"
)

const (
	raftDBFileName    = "raft.db"
	retainedSnapshots = 2

	transportMaxPool = 3
	transportTimeout = 5 * time.Second
)

// Node is one member of the cluster.
type Node struct {
	raft  *raft.Raft
	fsm   *fsm.FSM
	store *raftboltdb.BoltStore
}

// NewNode starts the node. On the first run it creates a cluster of just this
// node; later runs pick up the state in cfg.Dir. It returns before a leader is
// elected, so the first requests may fail with raft.ErrNotLeader.
func NewNode(cfg Config) (_ *Node, err error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}

	// 1. Open raft.db: the log, the current term and this node's vote.
	store, err := raftboltdb.NewBoltStore(filepath.Join(cfg.Dir, raftDBFileName))
	if err != nil {
		return nil, fmt.Errorf("open raft.db: %w", err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, store.Close())
		}
	}()

	// 2. Open snapshots/, where raft keeps the snapshots the FSM gives it.
	snapshots, err := raft.NewFileSnapshotStore(cfg.Dir, retainedSnapshots, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("open snapshot store: %w", err)
	}

	// Both may have just been created; make their names durable too.
	if err := engine.SyncDir(cfg.Dir); err != nil {
		return nil, fmt.Errorf("sync data dir: %w", err)
	}

	// 3. Listen for the other nodes. This does not connect to any of them.
	transport, err := raft.NewTCPTransport(cfg.RaftAddr, nil, transportMaxPool, transportTimeout, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("listen for raft on %s: %w", cfg.RaftAddr, err)
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, transport.Close())
		}
	}()

	raftConfig := cfg.raftConfig()

	// 4. On the first run only, write the list of members to raft.db. Raft
	// needs it to know how many votes make a majority.
	hasState, err := raft.HasExistingState(store, store, snapshots)
	if err != nil {
		return nil, fmt.Errorf("read raft state: %w", err)
	}

	if !hasState {
		members := raft.Configuration{
			Servers: []raft.Server{
				{
					ID:      raftConfig.LocalID,
					Address: raft.ServerAddress(cfg.RaftAddr),
				},
			},
		}

		err = raft.BootstrapCluster(raftConfig, store, store, snapshots, transport, members)
		if err != nil {
			return nil, fmt.Errorf("bootstrap: %w", err)
		}
	}

	// 5. Start raft. From here its own goroutines elect a leader and call
	// stateMachine.Apply for every committed command, old ones included.
	stateMachine := fsm.New()

	raftNode, err := raft.NewRaft(raftConfig, stateMachine, store, store, snapshots, transport)
	if err != nil {
		return nil, fmt.Errorf("start raft: %w", err)
	}

	return &Node{
		raft:  raftNode,
		fsm:   stateMachine,
		store: store,
	}, nil
}

// Get reads this node's map. It refuses on a node that does not think it is
// the leader, but it does not check with the others, so a leader that has just
// started or has been replaced can still return an old value.
func (n *Node) Get(key []byte) ([]byte, error) {
	if n.raft.State() != raft.Leader {
		return nil, raft.ErrNotLeader
	}

	return n.fsm.Get(key)
}

// Close stops raft, which also closes its transport, then closes raft.db.
func (n *Node) Close() error {
	return errors.Join(n.raft.Shutdown().Error(), n.store.Close())
}
