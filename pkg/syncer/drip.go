package syncer

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"dp2strm/pkg/db"
	"dp2strm/pkg/models"
)

// dripScheduler owns pacing state for drip auto-activations and reconciler placeholder refreshes.
type dripScheduler struct {
	mu                          sync.Mutex
	lastAutoActivatePace        time.Time
	reconcileRefreshPace        time.Duration
	hasTestReconcileRefreshPace bool
}

// SetTestReconcileRefreshPace overrides the pacing delay between reconciler S01E01 refreshes during tests.
func (s *Syncer) SetTestReconcileRefreshPace(d time.Duration) {
	s.drip.mu.Lock()
	s.drip.reconcileRefreshPace = d
	s.drip.hasTestReconcileRefreshPace = true
	s.drip.mu.Unlock()
}

func (s *Syncer) effectiveReconcileRefreshPace() time.Duration {
	s.drip.mu.Lock()
	hasOverride := s.drip.hasTestReconcileRefreshPace
	override := s.drip.reconcileRefreshPace
	s.drip.mu.Unlock()
	if hasOverride {
		return override
	}
	return 1 * time.Second
}

func (s *Syncer) waitAutoActivatePace(ctx context.Context) {
	delay := s.cfg.AutoActivatePaceDelay
	if delay <= 0 {
		return
	}
	s.drip.mu.Lock()
	since := time.Since(s.drip.lastAutoActivatePace)
	wait := delay - since
	s.drip.mu.Unlock()

	if wait > 0 {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}

	s.drip.mu.Lock()
	s.drip.lastAutoActivatePace = time.Now()
	s.drip.mu.Unlock()
}

// dripActivatorLoop periodically enqueues batches of unactivated series for gradual library growth.
func (s *Syncer) dripActivatorLoop(ctx context.Context) {
	defer s.workerWg.Done()

	interval := s.cfg.AutoActivateInterval
	if interval <= 0 {
		interval = 1 * time.Hour
	}
	orderLabel := s.cfg.EffectiveAutoActivateOrder()
	if orderLabel == "" {
		orderLabel = "provider"
	}
	log.Printf("[Drip] Background series auto-activation active (daily limit: %d, batch: %d, order: %s, interval: %v).",
		s.cfg.AutoActivateDailyLimit, s.cfg.AutoActivateBatchSize, orderLabel, interval)

	// Short initial delay so initial sync/reconciler settle cleanly
	select {
	case <-ctx.Done():
		return
	case <-time.After(30 * time.Second):
	}
	s.EnqueueDripBatch(ctx)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.EnqueueDripBatch(ctx)
		}
	}
}

// EnqueueDripBatch checks queue idle state, daily limits, VIP locks, and active Emby viewers,
// then enqueues eligible unactivated series at PriorityAutoActivate (5).
func (s *Syncer) EnqueueDripBatch(ctx context.Context) int {
	if s.database == nil || s.cfg.AutoActivateDailyLimit <= 0 {
		return 0
	}
	if s.IsVIPActivationInProgress() || s.isCircuitTripped() {
		return 0
	}
	if s.IsStagingInProgress() {
		log.Println("[Drip] Catalog staging in progress; deferring drip auto-activation batch.")
		return 0
	}
	higher, queuedDrip, qErr := s.database.CountActiveTasksByTier()
	if qErr != nil {
		log.Printf("[Drip] Error checking queue state: %v", qErr)
		return 0
	}
	if higher > 0 {
		log.Printf("[Drip] Deferring drip auto-activation batch: %d higher-priority task(s) still queued.", higher)
		return 0
	}
	if queuedDrip > 0 {
		log.Printf("[Drip] Deferring drip auto-activation batch: %d drip activation task(s) already queued.", queuedDrip)
		return 0
	}
	if s.cfg.AutoActivatePauseOnPlayback && s.embyClient != nil && s.embyClient.IsConfigured() && s.embyClient.HasActivePlayback(ctx) {
		log.Println("[Drip] Active Emby playback detected; deferring drip auto-activation batch.")
		return 0
	}

	usedToday, err := s.database.GetRecentAutoActivationCount(24 * time.Hour)
	if err != nil {
		log.Printf("[Drip] Error checking 24h auto-activation count: %v", err)
		return 0
	}
	remaining := s.cfg.AutoActivateDailyLimit - usedToday
	if remaining <= 0 {
		return 0
	}

	batchLimit := s.cfg.AutoActivateBatchSize
	if batchLimit <= 0 {
		batchLimit = 5
	}
	if remaining < batchLimit {
		batchLimit = remaining
	}

	order := s.cfg.EffectiveAutoActivateOrder()
	var anchorShard string
	var candidates []*db.SeriesState
	var shardingTV bool
	if s.IsShardingEnabledFor("series") {
		shardingTV = true
		anchorShard, candidates, err = s.database.GetDripActivationCandidatesSingleShard(order, batchLimit)
	} else {
		candidates, err = s.database.GetDripActivationCandidates(order, batchLimit)
	}
	if err != nil || len(candidates) == 0 {
		return 0
	}

	autoTokens := models.ParseAutoActivateOrder(order)
	hasAlpha := false
	for _, tok := range autoTokens {
		if tok == "alphabetical" {
			hasAlpha = true
			break
		}
	}
	var sortFields []string
	if !hasAlpha {
		sortFields = models.ParseIngestOrder(order)
	}

	enqueued := 0
	for _, cand := range candidates {
		var err error
		if len(sortFields) > 0 {
			sk := models.ComputeSortKey(sortFields, cand.LastModified, cand.Year, cand.Rating)
			err = s.database.EnqueueTaskWithSortKeyAndShard("series", cand.SeriesID, "activate", models.PriorityAutoActivate, sk, cand.Shard)
		} else {
			err = s.database.EnqueueTaskWithSortKeyAndShard("series", cand.SeriesID, "activate", models.PriorityAutoActivate, 0, cand.Shard)
		}
		if err == nil {
			enqueued++
		}
	}
	if enqueued > 0 {
		orderLabel := order
		if orderLabel == "" {
			orderLabel = "provider"
		}
		shardInfo := ""
		if shardingTV {
			label := anchorShard
			if label == "" {
				label = "legacy"
			}
			shardInfo = fmt.Sprintf(", shard: %s", label)
		}
		log.Printf("[Drip] Enqueued %d series for gradual auto-activation (order: %s%s, daily usage: %d/%d).",
			enqueued, orderLabel, shardInfo, usedToday, s.cfg.AutoActivateDailyLimit)
	}
	return enqueued
}
