// Package ingest accepts call-completion webhooks and processes them.
package ingest

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
)

// recordingWork stands in for downloading and transcoding a recording.
const recordingWork = 50 * time.Millisecond

// Service ingests webhook deliveries.
type Service struct {
	store        *store.Store
	cache        *stats.Cache
	rdb          *redis.Client // Connected for future shared-cache/job use; currently unused.
	log          *slog.Logger
	workerCtx    context.Context
	cancelWorker context.CancelFunc
	workers      sync.WaitGroup
}

// RestoreStats rebuilds this process's in-memory cache from the durable
// Postgres aggregate. Call it during startup before serving HTTP requests.
func (s *Service) RestoreStats(ctx context.Context) error {
	durable, err := s.store.AllAccountStats(ctx)
	if err != nil {
		return err
	}
	for accountID, st := range durable {
		s.cache.Restore(accountID, stats.AccountStats{
			CallCount:        st.CallCount,
			TotalDurationSec: st.TotalDurationSec,
		})
	}
	return nil
}

// New builds a Service.
func New(s *store.Store, c *stats.Cache, rdb *redis.Client, log *slog.Logger) *Service {
	workerCtx, cancelWorker := context.WithCancel(context.Background())
	return &Service{
		store: s, cache: c, rdb: rdb, log: log,
		workerCtx: workerCtx, cancelWorker: cancelWorker,
	}
}

// Shutdown waits for accepted background work to finish. If ctx expires, it
// cancels that work so shutdown remains bounded.
func (s *Service) Shutdown(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		s.workers.Wait()
		close(done)
	}()

	select {
	case <-done:
		s.cancelWorker()
		return nil
	case <-ctx.Done():
		s.cancelWorker()
		return ctx.Err()
	}
}

// Stats returns the cached totals for an account.
func (s *Service) Stats(accountID string) stats.AccountStats {
	return s.cache.Get(accountID)
}

// Ingest stores a delivery and kicks off processing. Processing runs
// asynchronously so the provider gets a fast acknowledgement.
func (s *Service) Ingest(ctx context.Context, evt Event) error {
	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}

	rec := store.Event{
		EventID:      evt.EventID,
		CallID:       evt.CallID,
		AccountID:    evt.AccountID,
		Status:       evt.Status,
		DurationSec:  evt.DurationSec,
		RecordingURL: evt.RecordingURL,
		OccurredAt:   evt.OccurredAt,
		Payload:      payload,
	}
	inserted, err := s.store.ProcessEvent(ctx, rec)
	if err != nil {
		return err
	}
	if !inserted {
		s.log.Info("duplicate delivery ignored", "event_id", evt.EventID)
		return nil
	}
	s.cache.Record(rec.AccountID, rec.DurationSec)

	// Recordings are slow to fetch, so that part does not block the provider.
	if rec.RecordingURL != "" {
		s.workers.Add(1)
		go func() {
			defer s.workers.Done()
			if err := s.processRecording(s.workerCtx, rec); err != nil {
				s.log.Error("process recording failed",
					"event_id", rec.EventID, "call_id", rec.CallID, "err", err)
			}
		}()
	}

	return nil
}

// processRecording downloads and transcodes the call recording, then marks
// the call as done.
func (s *Service) processRecording(ctx context.Context, rec store.Event) error {
	time.Sleep(recordingWork)
	return s.store.MarkRecordingProcessed(ctx, rec.CallID)
}
