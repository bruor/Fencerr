package syncer

import (
	"fmt"
	"strings"
	"time"

	"dp2strm/pkg/db"
)

// QueueProgressSummary captures queue status and Emby scan ETA projections.
type QueueProgressSummary struct {
	CompletedTasks    int64
	PendingTasks      int
	InProgressTasks   int
	FailedTasks       int
	RemainingTasks    int
	TotalTasks        int64
	ProgressPct       float64
	BatchSize         int
	RemainingBatches  int
	AvgScanDuration   time.Duration
	LastScanDuration  time.Duration
	CompletedScans    int64
	EstimatedDuration time.Duration
	HasScanHistory    bool
	MovieAdds         int
	MovieReconciles   int
	MovieDeletes      int
	SeriesAdds        int
	SeriesUpdates     int
	SeriesReconciles  int
	SeriesActivations int
	SeriesDeletes     int
}

func (p QueueProgressSummary) TotalMovies() int {
	return p.MovieAdds + p.MovieReconciles + p.MovieDeletes
}

func (p QueueProgressSummary) TotalSeries() int {
	return p.SeriesAdds + p.SeriesUpdates + p.SeriesReconciles + p.SeriesActivations + p.SeriesDeletes
}

// GetQueueProgressSummary queries SQLite queue counts and computes progress + ETA.
func (s *Syncer) GetQueueProgressSummary() QueueProgressSummary {
	s.progressMu.Lock()
	completed := s.completedTasks
	scans := s.completedScanCount
	totalScanDur := s.totalScanDuration
	lastScanDur := s.lastScanDuration
	s.progressMu.Unlock()

	var qStats db.QueueStats
	if s.database != nil {
		qStats, _ = s.database.GetDetailedQueueStats()
	}

	remaining := qStats.Pending + qStats.InProgress
	total := completed + int64(remaining)
	var pct float64
	if total > 0 {
		pct = (float64(completed) / float64(total)) * 100.0
	} else if completed > 0 && remaining == 0 {
		pct = 100.0
	}

	batchSize := s.embyItemBatchSize()
	remainingBatches := 0
	if remaining > 0 {
		remainingBatches = (remaining + batchSize - 1) / batchSize
	}

	var avgScanDur, estDur time.Duration
	hasHistory := scans > 0
	if hasHistory {
		avgScanDur = totalScanDur / time.Duration(scans)
		estDur = time.Duration(remainingBatches) * avgScanDur
	}

	return QueueProgressSummary{
		CompletedTasks:    completed,
		PendingTasks:      qStats.Pending,
		InProgressTasks:   qStats.InProgress,
		FailedTasks:       qStats.Failed,
		RemainingTasks:    remaining,
		TotalTasks:        total,
		ProgressPct:       pct,
		BatchSize:         batchSize,
		RemainingBatches:  remainingBatches,
		AvgScanDuration:   avgScanDur,
		LastScanDuration:  lastScanDur,
		CompletedScans:    scans,
		EstimatedDuration: estDur,
		HasScanHistory:    hasHistory,
		MovieAdds:         qStats.MovieAdds,
		MovieReconciles:   qStats.MovieReconciles,
		MovieDeletes:      qStats.MovieDeletes,
		SeriesAdds:        qStats.SeriesAdds,
		SeriesUpdates:     qStats.SeriesUpdates,
		SeriesReconciles:  qStats.SeriesReconciles,
		SeriesActivations: qStats.SeriesActivations,
		SeriesDeletes:     qStats.SeriesDeletes,
	}
}

func (s *Syncer) recordEmbyScanDuration(dur time.Duration) {
	s.progressMu.Lock()
	defer s.progressMu.Unlock()
	s.totalScanDuration += dur
	s.lastScanDuration = dur
	s.completedScanCount++
}

func (s *Syncer) resetCompletedTasks() {
	s.progressMu.Lock()
	defer s.progressMu.Unlock()
	s.completedTasks = 0
}

func (p QueueProgressSummary) ProgressString() string {
	return fmt.Sprintf("%d/%d (%.1f%%)", p.CompletedTasks, p.TotalTasks, p.ProgressPct)
}

func (p QueueProgressSummary) RemainingString() string {
	if p.RemainingTasks == 0 {
		return "0 tasks left"
	}
	var sections []string
	if mStr := formatActionBreakdown(p.TotalMovies(), "Movies", p.MovieAdds, 0, p.MovieReconciles, 0, p.MovieDeletes); mStr != "" {
		sections = append(sections, mStr)
	}
	if sStr := formatActionBreakdown(p.TotalSeries(), "Series", p.SeriesAdds, p.SeriesUpdates, p.SeriesReconciles, p.SeriesActivations, p.SeriesDeletes); sStr != "" {
		sections = append(sections, sStr)
	}
	breakdown := ""
	if len(sections) > 0 {
		breakdown = fmt.Sprintf(" [%s]", strings.Join(sections, " | "))
	}
	if p.RemainingBatches <= 1 {
		return fmt.Sprintf("%d task(s) remaining%s (~1 batch)", p.RemainingTasks, breakdown)
	}
	return fmt.Sprintf("%d task(s) remaining%s (~%d batches)", p.RemainingTasks, breakdown, p.RemainingBatches)
}

func (p QueueProgressSummary) EstimateString() string {
	if p.RemainingTasks == 0 {
		return "Sync complete"
	}
	if !p.HasScanHistory {
		return "Est. remaining: calculating after first scan..."
	}
	return fmt.Sprintf("Est. remaining: ~%s (avg %s/batch)", formatDuration(p.EstimatedDuration), formatDuration(p.AvgScanDuration))
}

func formatActionBreakdown(total int, label string, adds, updates, reconciles, acts, dels int) string {
	if total == 0 {
		return ""
	}
	var sub []string
	if adds > 0 {
		sub = append(sub, fmt.Sprintf("%d Adds", adds))
	}
	if updates > 0 {
		sub = append(sub, fmt.Sprintf("%d Updates", updates))
	}
	if reconciles > 0 {
		sub = append(sub, fmt.Sprintf("%d Reconciles", reconciles))
	}
	if acts > 0 {
		sub = append(sub, fmt.Sprintf("%d Activations", acts))
	}
	if dels > 0 {
		sub = append(sub, fmt.Sprintf("%d Deletes", dels))
	}
	if len(sub) == 0 {
		return fmt.Sprintf("%d %s", total, label)
	}
	return fmt.Sprintf("%d %s: %s", total, label, strings.Join(sub, ", "))
}

func formatDuration(d time.Duration) string {
	if d <= 0 {
		return "0s"
	}
	d = d.Round(time.Second)
	h := int(d.Hours())
	m := int(d.Minutes()) % 60
	sec := int(d.Seconds()) % 60
	if h > 0 {
		if m > 0 {
			return fmt.Sprintf("%dh %02dm", h, m)
		}
		return fmt.Sprintf("%dh", h)
	}
	if m > 0 {
		if sec > 0 {
			return fmt.Sprintf("%dm %02ds", m, sec)
		}
		return fmt.Sprintf("%dm", m)
	}
	return fmt.Sprintf("%ds", sec)
}
