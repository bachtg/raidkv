package engine

import (
	"bytes"
	"errors"
	"fmt"
)

// ErrSeqGap is returned by Apply when a record skips past the next seq.
var ErrSeqGap = errors.New("engine: seq gap")

// Apply writes a batch of records from the primary, keeping their seqs, with
// one write and one fsync. A backup always fsyncs here, whatever its sync
// mode. Records already applied are skipped; any other seq that does not
// continue the log rejects the whole batch before anything is written.
func (e *walEngine) Apply(recs []Record) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	for e.snapshotting {
		e.syncCond.Wait()
	}

	if e.closed {
		return ErrClosed
	}

	var (
		encodedRecords = make([]byte, 0)
		seqNumber      = e.sequenceNumber
		lastSeqnumber  = e.sequenceNumber
		appliedRecords = make([]Record, 0, len(recs))
	)

	for _, rec := range recs {
		var (
			op    = operationPut
			key   = rec.Key
			value = rec.Value
		)

		if rec.Delete {
			op = operationDel
		}

		if err := validate(key, value); err != nil {
			return err
		}

		if rec.Seq <= seqNumber {
			continue
		}

		if rec.Seq != lastSeqnumber+1 {
			return fmt.Errorf("%w: got seq %d, want %d", ErrSeqGap, rec.Seq, lastSeqnumber+1)
		}

		lastSeqnumber = rec.Seq
		encodedRecord := encodeRecord(rec.Seq, op, key, value)
		encodedRecords = append(encodedRecords, encodedRecord...)

		appliedRecords = append(appliedRecords, rec)
	}

	if len(appliedRecords) == 0 {
		return nil
	}

	e.sequenceNumber = lastSeqnumber

	_, err := e.file.Write(encodedRecords)
	if err != nil {
		panic(fmt.Sprintf("wal: write failed, log may hold a partial record: %v", err))
	}

	e.written += int64(len(encodedRecords))
	e.walSize += int64(len(encodedRecords))

	if err := e.file.Sync(); err != nil {
		panic(fmt.Sprintf("wal: fsync failed, cannot guarantee durability: %v", err))
	}

	e.syncedSeq = e.sequenceNumber
	e.synced = e.written

	for _, rec := range appliedRecords {
		var (
			op    = operationPut
			key   = string(rec.Key)
			value = bytes.Clone(rec.Value) // the map must not share the caller's slice
		)

		if rec.Delete {
			op = operationDel
		}

		e.apply(op, key, value)
	}

	e.maybeSnapshot()

	return nil
}

// LastSeq returns the highest seq written, fsynced or not.
func (e *walEngine) LastSeq() int64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.sequenceNumber
}
