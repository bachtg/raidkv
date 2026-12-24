package cluster

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	api "github.com/bachtg/raidkv/api/raidkv/v1"
	"github.com/bachtg/raidkv/internal/engine"
)

// enqueueTimeout bounds the wait for raft to accept a command, not the wait
// for the command to commit.
const enqueueTimeout = 5 * time.Second

// Put returns once the write is committed and in this node's map.
func (n *Node) Put(ctx context.Context, key, value []byte) error {
	return n.propose(ctx, &api.Command{
		Op:    api.Op_OP_PUT,
		Key:   key,
		Value: value,
	})
}

// Delete returns once the delete is committed and applied to this node's map.
func (n *Node) Delete(ctx context.Context, key []byte) error {
	return n.propose(ctx, &api.Command{
		Op:  api.Op_OP_DELETE,
		Key: key,
	})
}

// propose puts cmd in the raft log and waits until it is committed and
// applied. If ctx ends first the command may still be applied later.
func (n *Node) propose(ctx context.Context, cmd *api.Command) error {
	// 1. Check before proposing: once in the log, every node has to apply it.
	if len(cmd.GetKey()) > engine.MaxKeyLength {
		return fmt.Errorf("%w: key length %d exceeds limit %d", engine.ErrInvalidArgument, len(cmd.GetKey()), engine.MaxKeyLength)
	}

	if len(cmd.GetValue()) > engine.MaxValueLength {
		return fmt.Errorf("%w: value length %d exceeds limit %d", engine.ErrInvalidArgument, len(cmd.GetValue()), engine.MaxValueLength)
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	// 2. Raft only takes bytes. FSM.Apply decodes them on every node.
	data, err := proto.Marshal(cmd)
	if err != nil {
		return fmt.Errorf("encode command: %w", err)
	}

	// 3. Hand it to raft. Apply queues the command, Error waits until it is
	// committed and applied. Neither takes a ctx, so wait in a goroutine; the
	// buffer lets it finish even when nobody is listening anymore.
	done := make(chan error, 1)
	go func() {
		future := n.raft.Apply(data, enqueueTimeout)
		done <- future.Error()
	}()

	// 4. Stop waiting when ctx ends. That does not take the command back.
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
