package syncer

import (
	"context"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"dp2strm/pkg/db"
	"dp2strm/pkg/emby"
	"dp2strm/pkg/models"
	"dp2strm/pkg/source/xc"
)

// Syncer coordinates XC catalog staging, unified queue workers, drip auto-activation,
// disk reconciliation, and Emby indexing & healing.
type Syncer struct {
	cfg        *models.Config
	source     *xc.Client
	embyClient *emby.Client
	healer     *emby.Healer
	database   *db.DB

	mu             sync.Mutex
	circuitTripped bool
	stagingActive  atomic.Bool
	workerCancel   context.CancelFunc
	workerWg       sync.WaitGroup

	// VIP activation lock
	activationMu      sync.Mutex
	activationCond    *sync.Cond
	activeActivations int64
	interruptedScan   bool

	// Pending upstream last_modified stamps captured by StageCatalog for activated series
	pendingModMu sync.Mutex
	pendingMod   map[int]int64

	// Pace tracking for drip activations
	paceMu               sync.Mutex
	lastAutoActivatePace time.Time

	// Queue progress & Emby scan duration metrics
	progressMu         sync.Mutex
	completedTasks     int64
	completedScanCount int64
	totalScanDuration  time.Duration
	lastScanDuration   time.Duration
}

// NewSyncer initializes a unified v2 Syncer.
func NewSyncer(cfg *models.Config, source *xc.Client, database *db.DB) *Syncer {
	embyClient := emby.NewClient(cfg)
	s := &Syncer{
		cfg:        cfg,
		source:     source,
		embyClient: embyClient,
		database:   database,
		pendingMod: make(map[int]int64),
	}
	s.activationCond = sync.NewCond(&s.activationMu)
	var probeFn func(context.Context, string) (int, error)
	if source != nil {
		probeFn = source.ProbeStreamURL
	}
	s.healer = emby.NewHealer(embyClient, cfg, probeFn, s.refreshUpstreamOnPlaybackHeal)
	return s
}

// EmbyClient returns the Syncer's Emby API client.
func (s *Syncer) EmbyClient() *emby.Client {
	return s.embyClient
}

// Healer returns the Syncer's Emby stale-metadata & playback healer.
func (s *Syncer) Healer() *emby.Healer {
	return s.healer
}

func (s *Syncer) isCircuitTripped() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.circuitTripped
}

func (s *Syncer) tripCircuitBreaker() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.circuitTripped {
		s.circuitTripped = true
		log.Println("[Syncer] Circuit breaker tripped due to HTTP 429 Rate Limit from XC source! Halting current pass.")
	}
}

func (s *Syncer) resetCircuitBreaker() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.circuitTripped = false
}

func (s *Syncer) setPendingSeriesLastMod(seriesID int, lastMod int64) {
	if lastMod <= 0 {
		return
	}
	s.pendingModMu.Lock()
	if cur, ok := s.pendingMod[seriesID]; !ok || lastMod > cur {
		s.pendingMod[seriesID] = lastMod
	}
	s.pendingModMu.Unlock()
}

func (s *Syncer) consumePendingSeriesLastMod(seriesID int) int64 {
	s.pendingModMu.Lock()
	val := s.pendingMod[seriesID]
	delete(s.pendingMod, seriesID)
	s.pendingModMu.Unlock()
	return val
}

// BeginVIPActivation acquires a reference-counted VIP activation lock, interrupts any active
// Emby global library scan, and pauses background batch workers until VIP work finishes.
func (s *Syncer) BeginVIPActivation(ctx context.Context, seriesID int) func() {
	s.activationMu.Lock()
	s.activeActivations++
	activeCount := s.activeActivations
	s.activationMu.Unlock()

	log.Printf("[VIP Activation] VIP lock acquired for Series ID %d (active: %d). Pausing background batch workers...", seriesID, activeCount)
	if cancelled, _ := s.CancelRunningEmbyScan(ctx); cancelled {
		s.activationMu.Lock()
		s.interruptedScan = true
		s.activationMu.Unlock()
	}

	return func() {
		s.activationMu.Lock()
		s.activeActivations--
		if s.activeActivations < 0 {
			s.activeActivations = 0
		}
		remaining := s.activeActivations
		shouldRecallScan := false
		if remaining == 0 {
			shouldRecallScan = s.interruptedScan
			s.interruptedScan = false
		}
		s.activationMu.Unlock()

		if remaining == 0 {
			if shouldRecallScan && s.embyClient != nil && s.embyClient.IsConfigured() {
				log.Println("[VIP Activation] Recalling interrupted Emby library scan before resuming background workers...")
				_ = s.embyClient.TriggerGlobalRefresh(ctx)
				time.Sleep(2 * time.Second)
			}
			s.activationMu.Lock()
			s.activationCond.Broadcast()
			s.activationMu.Unlock()
			log.Println("[VIP Activation] All VIP series activations completed. Resuming background workers.")
		} else {
			log.Printf("[VIP Activation] VIP activation for Series ID %d completed (%d still active).", seriesID, remaining)
		}
	}
}

// WaitForVIPActivations blocks while any VIP series activation is active.
func (s *Syncer) WaitForVIPActivations(ctx context.Context) {
	s.activationMu.Lock()
	defer s.activationMu.Unlock()
	for s.activeActivations > 0 {
		select {
		case <-ctx.Done():
			return
		default:
		}
		s.activationCond.Wait()
	}
}

// IsVIPActivationInProgress returns true if any VIP series activation is active.
func (s *Syncer) IsVIPActivationInProgress() bool {
	s.activationMu.Lock()
	defer s.activationMu.Unlock()
	return s.activeActivations > 0
}

// IsStagingInProgress returns true while StageCatalog is running.
func (s *Syncer) IsStagingInProgress() bool {
	return s.stagingActive.Load()
}

// CancelRunningEmbyScan cancels any active global Emby library scan.
func (s *Syncer) CancelRunningEmbyScan(ctx context.Context) (bool, error) {
	if s.embyClient != nil && s.embyClient.IsConfigured() {
		return s.embyClient.CancelRunningLibraryScan(ctx)
	}
	return false, nil
}

// StartWorkers discovers Emby libraries, resets interrupted queue tasks, and launches the single
// coordinated worker, async reconciler, and drip activator (if enabled).
func (s *Syncer) StartWorkers(ctx context.Context) {
	if s.embyClient != nil && s.embyClient.IsConfigured() {
		if err := s.embyClient.DiscoverLibraries(ctx); err != nil {
			log.Printf("[Emby] Library auto-discovery notice: %v", err)
		}
	}

	if s.database != nil {
		if err := s.database.ResetInProgressTasks(); err != nil {
			log.Printf("[Syncer] Error resetting in-progress tasks: %v", err)
		}
		if normalized, err := s.database.NormalizeAutoActivatePriorities(); err != nil {
			log.Printf("[Syncer] Error normalizing drip activation priorities: %v", err)
		} else if normalized > 0 {
			log.Printf("[Syncer] Demoted %d queued drip activation task(s) to idle priority (%d)", normalized, models.PriorityAutoActivate)
		}
		if pruned, err := s.database.DeduplicateQueue(); err != nil {
			log.Printf("[Syncer] Error deduplicating queue: %v", err)
		} else if pruned > 0 {
			log.Printf("[Syncer] Pruned %d duplicate queue task(s)", pruned)
		}
		if updated, err := s.database.RefreshPendingSortKeys(s.cfg.IngestOrder, s.cfg.EffectiveAutoActivateOrder()); err != nil {
			log.Printf("[Syncer] Error refreshing queue sort keys: %v", err)
		} else if updated > 0 {
			log.Printf("[Syncer] Refreshed sort keys for %d pending queue task(s)", updated)
		}
	}

	workerCtx, cancel := context.WithCancel(ctx)
	s.workerCancel = cancel

	orderLabel := s.cfg.IngestOrder
	if orderLabel == "" {
		orderLabel = "provider"
	}
	summary := s.GetQueueProgressSummary()
	log.Printf("[Queue] Starting coordinated Emby ingestion worker (Item Batch: %d, Episode Batch: %d, Order: %s) | Initial Queue: %s | %s",
		s.embyItemBatchSize(), s.embyEpisodeBatchSize(), orderLabel, summary.RemainingString(), summary.EstimateString())

	s.workerWg.Add(1)
	go s.embyWorkerLoop(workerCtx)

	s.workerWg.Add(1)
	go s.reconcilerLoop(workerCtx)

	if s.cfg.AutoActivateDailyLimit > 0 {
		s.workerWg.Add(1)
		go s.dripActivatorLoop(workerCtx)
	}
}

// StopWorkers stops all background worker goroutines cleanly.
func (s *Syncer) StopWorkers() {
	if s.workerCancel != nil {
		s.workerCancel()
	}
	s.workerWg.Wait()
}

// RunOnce executes a unified single sync pass (StageCatalog + draining queued disk writes up to limit).
// When dryRun is true, logs staged counts without modifying SQLite or disk.
func (s *Syncer) RunOnce(ctx context.Context, dryRun bool, limit int) error {
	if dryRun {
		return s.DryRunCatalog(ctx)
	}

	if err := s.StageCatalog(ctx); err != nil {
		return err
	}
	if s.database == nil {
		return nil
	}
	if err := s.database.ResetInProgressTasks(); err != nil {
		return err
	}

	preferredType := "series"
	processedNew := 0
	var batchTasks []*models.QueueItem
	var batchPass1 int
	var batchEpisodes int

	flush := func() {
		if len(batchTasks) == 0 {
			return
		}
		if batchPass1 > 0 || batchEpisodes > 0 {
			s.flushEmbyBatch(ctx, batchTasks, batchPass1, batchEpisodes, false)
		} else {
			s.flushMaintenanceBatch(ctx, batchTasks, 0)
		}
		batchTasks = nil
		batchPass1 = 0
		batchEpisodes = 0
	}

	for {
		if limit > 0 && processedNew >= limit {
			break
		}
		task, err := s.database.PopNextTask(preferredType)
		if err != nil {
			return fmt.Errorf("queue pop failed: %w", err)
		}
		if task == nil {
			break
		}
		if task.ItemType == "series" {
			preferredType = "movie"
		} else {
			preferredType = "series"
		}

		pErr, summary := s.processQueueTask(ctx, task)
		if pErr != nil {
			log.Printf("[Queue] Task %d failed (%s %d: %s): %v", task.ID, task.ItemType, task.ItemID, task.Action, pErr)
			_ = s.database.MarkTaskFailed(task.ID, pErr.Error())
			continue
		}

		batchTasks = append(batchTasks, task)
		if summary != nil {
			if summary.Pass1Files > 0 {
				batchPass1++
				processedNew++
			}
			batchEpisodes += summary.EpisodeFiles
		}

		if batchPass1 >= s.embyItemBatchSize() || batchEpisodes >= s.embyEpisodeBatchSize() {
			flush()
		}
	}
	flush()

	return nil
}

func (s *Syncer) embyItemBatchSize() int {
	if s.cfg != nil && s.cfg.EmbyBatchSize > 0 {
		return s.cfg.EmbyBatchSize
	}
	return 25
}

func (s *Syncer) embyEpisodeBatchSize() int {
	if s.cfg != nil && s.cfg.EmbyEpisodeBatchSize > 0 {
		return s.cfg.EmbyEpisodeBatchSize
	}
	return 150
}

func (s *Syncer) triggerEmbyRefresh(ctx context.Context) {
	if s.embyClient == nil || !s.embyClient.IsConfigured() {
		return
	}
	log.Println("[Emby] Triggering Emby library rescan and waiting for Idle...")
	scanStart := time.Now()
	_ = s.embyClient.TriggerGlobalRefresh(ctx)
	time.Sleep(2 * time.Second)
	if s.embyClient.WaitForScanCompletion(ctx, 24*time.Hour) {
		scanDur := time.Since(scanStart)
		s.recordEmbyScanDuration(scanDur)
		log.Printf("[Emby] Library scan complete in %s.", formatDuration(scanDur))
	}
}
