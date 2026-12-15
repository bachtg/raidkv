package server

import "fmt"

// ReplicationMode says when the primary acks a write.
type ReplicationMode int

const (
	// ReplicationAsync acks once the write is durable on the primary. The
	// backup catches up later, so failing over can lose acked writes.
	ReplicationAsync ReplicationMode = iota
	// ReplicationSync also waits until the backup has the write durably. If
	// the backup is down, writes wait.
	ReplicationSync
)

func (m ReplicationMode) String() string {
	switch m {
	case ReplicationAsync:
		return "async"
	case ReplicationSync:
		return "sync"
	default:
		return fmt.Sprintf("ReplicationMode(%d)", int(m))
	}
}

// ParseReplicationMode reads the -replication flag.
func ParseReplicationMode(s string) (ReplicationMode, error) {
	switch s {
	case "async":
		return ReplicationAsync, nil
	case "sync":
		return ReplicationSync, nil
	default:
		return 0, fmt.Errorf("unknown replication mode %q: want async or sync", s)
	}
}
