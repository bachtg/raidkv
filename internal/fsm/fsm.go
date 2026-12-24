// Package fsm holds the data of a cluster node: a map that changes only when
// raft hands it a committed command.
package fsm

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/hashicorp/raft"
	"google.golang.org/protobuf/proto"

	api "github.com/bachtg/raidkv/api/raidkv/v1"
	"github.com/bachtg/raidkv/internal/engine"
)

var errNoSnapshot = errors.New("fsm: snapshots are not implemented yet")

// FSM is the finite state machine raft drives. Every node applies the same
// commands in the same order, so every node ends up with the same map.
type FSM struct {
	mu      sync.RWMutex
	storage map[string][]byte
}

var _ raft.FSM = (*FSM)(nil)

func New() *FSM {
	return &FSM{
		storage: make(map[string][]byte),
	}
}

// Apply runs one committed command. Raft calls it from a single goroutine, in
// log order. It is the only place that changes the map.
//
// It panics on a command it cannot read: skipping it would leave this node
// with a different map than the others, without anyone noticing.
func (f *FSM) Apply(log *raft.Log) any {
	// 1. Turn the bytes from the log back into a command.
	var cmd api.Command
	if err := proto.Unmarshal(log.Data, &cmd); err != nil {
		panic(fmt.Sprintf("fsm: decode command at index %d: %v", log.Index, err))
	}

	// 2. Run it on the map. Get reads the map at the same time, hence the lock.
	f.mu.Lock()
	defer f.mu.Unlock()

	switch cmd.GetOp() {
	case api.Op_OP_PUT:
		f.storage[string(cmd.GetKey())] = cmd.GetValue()
	case api.Op_OP_DELETE:
		delete(f.storage, string(cmd.GetKey()))
	default:
		panic(fmt.Sprintf("fsm: unknown op %v at index %d", cmd.GetOp(), log.Index))
	}

	return nil
}

// Get reads this node's own map, which may be behind the rest of the cluster.
func (f *FSM) Get(key []byte) ([]byte, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()

	value, ok := f.storage[string(key)]
	if !ok {
		return nil, engine.ErrNotFound
	}

	return bytes.Clone(value), nil
}

// Snapshot is not implemented yet; the node keeps raft from calling it.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	return nil, errNoSnapshot
}

// Restore is not implemented yet; without snapshots there is nothing to load.
func (f *FSM) Restore(snapshot io.ReadCloser) error {
	return errors.Join(errNoSnapshot, snapshot.Close())
}
