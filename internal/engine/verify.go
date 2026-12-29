package engine

import (
	"fmt"

	"github.com/thisaruRasanjana/agentwal/internal/blobstore"
	"github.com/thisaruRasanjana/agentwal/internal/eventlog"
	"github.com/thisaruRasanjana/agentwal/internal/events"
)

// VerifyRunReport combines WAL integrity and referenced blob SHA-256 verification.
type VerifyRunReport struct {
	WAL          eventlog.VerifyReport
	BlobsChecked int
	BlobsFailed  int
}

// LoadEnvelopes reads all valid envelopes for runID strictly read-only
// (never creates, truncates, or deletes files, and takes no writer lock).
func LoadEnvelopes(dataDir, runID string) ([]events.Envelope, error) {
	lockHeld, err := IsLocked(dataDir, runID)
	if err != nil {
		return nil, err
	}
	recs, err := eventlog.ReadAll(runDir(dataDir, runID), eventlog.VerifyOptions{
		RunID:    runID,
		LockHeld: lockHeld,
	})
	if err != nil {
		return nil, err
	}
	envs := make([]events.Envelope, 0, len(recs))
	for _, rec := range recs {
		env, err := events.Decode(rec.Payload)
		if err != nil {
			return nil, fmt.Errorf("engine: decode seq %d: %w", rec.Seq, err)
		}
		envs = append(envs, env)
	}
	return envs, nil
}

// VerifyRun checks WAL framing, header/record CRCs, seq continuity, and every
// referenced blob's SHA-256 digest without taking a writer lock.
func VerifyRun(dataDir, runID string) (VerifyRunReport, error) {
	var rep VerifyRunReport
	lockHeld, err := IsLocked(dataDir, runID)
	if err != nil {
		return rep, err
	}
	walRep, err := eventlog.Verify(runDir(dataDir, runID), eventlog.VerifyOptions{
		RunID:    runID,
		LockHeld: lockHeld,
	})
	rep.WAL = walRep
	if err != nil {
		return rep, err
	}

	envs, err := LoadEnvelopes(dataDir, runID)
	if err != nil {
		return rep, err
	}

	bs, err := blobstore.Open(blobsDir(dataDir))
	if err != nil {
		return rep, err
	}

	seen := make(map[string]bool)
	var firstErr error
	checkRef := func(ref events.ContentRef) {
		if ref.BlobRef == "" || seen[ref.BlobRef] {
			return
		}
		seen[ref.BlobRef] = true
		rep.BlobsChecked++
		if err := bs.Verify(blobstore.Ref(ref.BlobRef)); err != nil {
			rep.BlobsFailed++
			if firstErr == nil {
				firstErr = fmt.Errorf("blob %s: %w", ref.BlobRef, err)
			}
		}
	}

	for _, env := range envs {
		switch env.Type {
		case events.LLMRequested:
			p, err := events.DecodePayload[events.LLMRequestedPayload](env)
			if err != nil {
				return rep, err
			}
			checkRef(p.RequestRef)
		case events.LLMResponded:
			p, err := events.DecodePayload[events.LLMRespondedPayload](env)
			if err != nil {
				return rep, err
			}
			checkRef(p.ResponseRef)
			for _, tc := range p.ToolCalls {
				checkRef(tc.ArgsRef)
			}
		case events.ToolCallIntended:
			p, err := events.DecodePayload[events.ToolCallIntendedPayload](env)
			if err != nil {
				return rep, err
			}
			for _, c := range p.Calls {
				checkRef(c.ArgsRef)
			}
		case events.ToolCallFinished:
			p, err := events.DecodePayload[events.ToolCallFinishedPayload](env)
			if err != nil {
				return rep, err
			}
			checkRef(p.ResultRef)
		}
	}

	if firstErr != nil {
		return rep, firstErr
	}
	return rep, nil
}
