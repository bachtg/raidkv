package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"google.golang.org/grpc"

	"github.com/bachtg/raidkv/internal/cluster"
	"github.com/bachtg/raidkv/internal/engine"
	"github.com/bachtg/raidkv/internal/server"
)

// clusterFlags are the flags that mean something together with -id.
var clusterFlags = map[string]bool{
	"id":        true,
	"raft-addr": true,
	"addr":      true,
	"data-dir":  true,
}

// checkClusterFlags rejects flags of the single-node server, which would
// otherwise be ignored without a word.
func checkClusterFlags() error {
	var err error
	flag.Visit(func(f *flag.Flag) {
		if !clusterFlags[f.Name] {
			err = errors.Join(err, fmt.Errorf("-%s has no effect with -id", f.Name))
		}
	})

	return err
}

// runCluster serves one raft node until SIGINT or SIGTERM.
func runCluster(addr string, cfg cluster.Config) (err error) {
	// 1. Create the data dir and lock it, so two servers never share a raft.db.
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return fmt.Errorf("create data dir: %w", err)
	}

	// MkdirAll may have just created the dir; make its name durable too.
	if err := engine.SyncDir(filepath.Dir(cfg.Dir)); err != nil {
		return fmt.Errorf("sync parent of data dir: %w", err)
	}

	unlock, err := lockDataDir(cfg.Dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, unlock()) }()

	// 2. Listen for clients first: a taken port fails before raft starts.
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	defer lis.Close()

	// 3. Start the raft node, then the gRPC server on top of it.
	node, err := cluster.NewNode(cfg)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, node.Close()) }()

	g, err := server.NewClusterGRPCServer(node)
	if err != nil {
		return err
	}

	// 4. On a signal, let running requests finish. The defers above then stop
	// raft and release the lock, in that order.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		stop() // a second signal kills the process
		slog.Info("shutting down")
		shutdown(g)
	}()

	// 5. Serve until shutdown.
	slog.Info("listening", "id", cfg.ID, "addr", lis.Addr().String(), "raft_addr", cfg.RaftAddr, "dir", cfg.Dir)
	if err := g.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}

	return nil
}
