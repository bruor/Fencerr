package emby

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// BatchSyncResult summarizes closed-loop Emby ingestion observation for a single-library batch.
type BatchSyncResult struct {
	Duration         time.Duration
	UsedRealtime     bool
	FallbackScan     bool
	InterruptedByVIP bool
	BeforeCount      int
	AfterCount       int
	HasAfterCount    bool
	Verified         bool
}

func (c *Client) getRefreshLibraryState(ctx context.Context) (running bool, pct float64) {
	req, err := c.newRequest(ctx, http.MethodGet, fmt.Sprintf("%s/ScheduledTasks", strings.TrimRight(c.cfg.EmbyURL, "/")), nil)
	if err != nil {
		return false, 0
	}
	resp, err := c.httpClient.Do(req)
	if err != nil || resp == nil {
		return false, 0
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, 0
	}

	var tasks []struct {
		Key                       string  `json:"Key"`
		State                     string  `json:"State"`
		CurrentProgressPercentage float64 `json:"CurrentProgressPercentage"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tasks); err != nil {
		return false, 0
	}
	for _, t := range tasks {
		if t.Key == "RefreshLibrary" && t.State == "Running" {
			return true, t.CurrentProgressPercentage
		}
	}
	return false, 0
}

// WaitForLibraryBatchSync adapts batch synchronization to the target library's Real-Time
// Monitoring configuration, waits for Emby pickup and completion with progress/stall telemetry,
// falls back automatically if RTM does not pick up files, and verifies indexed library deltas
// (positive expectedDelta for net additions, negative for net deletions).
func (c *Client) WaitForLibraryBatchSync(
	ctx context.Context,
	itemType string,
	beforeCount int,
	expectedDelta int,
	sampleCheckFn func(context.Context) bool,
	isVIPActive func() bool,
) BatchSyncResult {
	return c.WaitForLibraryBatchSyncForShard(ctx, itemType, "", beforeCount, expectedDelta, sampleCheckFn, isVIPActive)
}

// WaitForLibraryBatchSyncForShard adapts batch synchronization for a specific shard or legacy root,
// pausing RTM pickup timeouts while another Emby library is actively scanning, targeting only the
// affected shard/location Folder ItemId when triggering explicit or fallback refreshes, verifying
// signed count deltas (positive for net additions, negative for net deletions), and allowing a
// short multi-poll settle grace after shard refreshes.
func (c *Client) WaitForLibraryBatchSyncForShard(
	ctx context.Context,
	itemType string,
	shard string,
	beforeCount int,
	expectedDelta int,
	sampleCheckFn func(context.Context) bool,
	isVIPActive func() bool,
) BatchSyncResult {
	res := BatchSyncResult{BeforeCount: beforeCount}
	if !c.IsConfigured() {
		res.Verified = true
		return res
	}

	defer c.setActiveScanStatus("", 0, false)
	scanStart := time.Now()
	pollInterval := c.effectivePollInterval()
	sawScan := false

	countDeltaSatisfied := func(after int) bool {
		if beforeCount < 0 {
			return false
		}
		if expectedDelta > 0 {
			return after >= beforeCount+expectedDelta
		}
		if expectedDelta < 0 {
			return after <= beforeCount+expectedDelta
		}
		return false
	}

	sleepOrCancel := func(d time.Duration) bool {
		if d <= 0 {
			return ctx.Err() == nil
		}
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-t.C:
			return true
		}
	}

	if c.HasRealtimeMonitor(itemType) {
		res.UsedRealtime = true
		monitorDelay := c.effectiveMonitorDelay()
		pickupWindow := monitorDelay + c.effectiveRTMPickupGrace()
		pickupDeadline := time.Now().Add(pickupWindow)
		crossLibWaitTotal := time.Duration(0)
		maxCrossLibWait := c.effectiveMaxCrossLibWait()
		sampleCheckEveryTick := c.effectiveSampleCheckEveryTick()
		pollNum := 0

		for {
			if ctx.Err() != nil {
				res.Duration = time.Since(scanStart)
				return res
			}
			if isVIPActive != nil && isVIPActive() {
				res.InterruptedByVIP = true
				res.Duration = time.Since(scanStart)
				return res
			}

			var vfPct float64
			var vfActive, anyActive bool
			var otherType string
			if vfs, vfErr := c.fetchVirtualFolders(ctx); vfErr == nil {
				vfPct, vfActive = c.libraryRefreshProgressFromFolders(vfs, itemType)
				_, otherType, _, anyActive = c.anyLibraryRefreshProgressFromFolders(vfs)
			}
			schedRunning, schedPct := c.getRefreshLibraryState(ctx)
			if vfActive || schedRunning {
				sawScan = true
				if vfActive {
					c.setActiveScanStatus(itemType, vfPct, true)
				} else {
					c.setActiveScanStatus("global", schedPct, true)
				}
				break
			}

			if (expectedDelta != 0 || sampleCheckFn != nil) &&
				(pollNum%5 == 0 || (time.Since(scanStart) >= monitorDelay && pollNum%2 == 0) || sampleCheckEveryTick) {
				if expectedDelta != 0 {
					if after, err := c.GetLibraryItemCount(ctx, itemType); err == nil && countDeltaSatisfied(after) {
						// For mixed batches with net negative delta (e.g., 1 add + 3 deletes), ensure the added
						// sample is also indexed before early-exiting on count decrease alone.
						if expectedDelta > 0 || sampleCheckFn == nil || (time.Since(scanStart) >= monitorDelay && sampleCheckFn(ctx)) {
							res.AfterCount = after
							res.HasAfterCount = true
							res.Verified = true
							res.Duration = time.Since(scanStart)
							return res
						}
					}
				}
				if sampleCheckFn != nil && time.Since(scanStart) >= monitorDelay && sampleCheckFn(ctx) {
					if after, err := c.GetLibraryItemCount(ctx, itemType); err == nil {
						res.AfterCount = after
						res.HasAfterCount = true
					}
					res.Verified = true
					res.Duration = time.Since(scanStart)
					return res
				}
			}

			if anyActive && otherType != itemType && crossLibWaitTotal < maxCrossLibWait {
				ext := pollInterval
				if crossLibWaitTotal+ext > maxCrossLibWait {
					ext = maxCrossLibWait - crossLibWaitTotal
				}
				pickupDeadline = pickupDeadline.Add(ext)
				crossLibWaitTotal += ext
			}

			if time.Now().After(pickupDeadline) {
				if strings.TrimSpace(shard) != "" {
					log.Printf("[Emby] Real-Time Monitoring did not pick up %s shard %s batch within %s (possible network mount or inotify watch limit); falling back to targeted shard refresh...",
						itemType, strings.TrimSpace(shard), pickupWindow.Round(time.Second))
				} else {
					log.Printf("[Emby] Real-Time Monitoring did not pick up %s batch within %s (possible network mount or inotify watch limit); falling back to targeted library refresh...",
						itemType, pickupWindow.Round(time.Second))
				}
				res.FallbackScan = true
				_ = c.TriggerShardRefresh(ctx, itemType, shard)
				if !sleepOrCancel(c.effectivePostTriggerSettle()) {
					res.Duration = time.Since(scanStart)
					return res
				}
				break
			}

			pollNum++
			if !sleepOrCancel(pollInterval) {
				res.Duration = time.Since(scanStart)
				return res
			}
		}
	} else {
		res.UsedRealtime = false
		_ = c.TriggerShardRefresh(ctx, itemType, shard)
		if !sleepOrCancel(c.effectivePostTriggerSettle()) {
			res.Duration = time.Since(scanStart)
			return res
		}
	}

	// Phase 2: Wait for active refresh completion with milestone and stall telemetry.
	lastLoggedPct := -1
	lastProgressVal := -1.0
	lastProgressAt := time.Now()
	stalledLogged := false
	stallWarnAfter := c.effectiveStallWarnAfter()
	initialIdleChecks := 0
	usedFallbackOrDirect := res.FallbackScan || !res.UsedRealtime
	maxIdleChecks := 1
	if usedFallbackOrDirect {
		maxIdleChecks = 3
	}

	for {
		if ctx.Err() != nil {
			res.Duration = time.Since(scanStart)
			return res
		}
		if isVIPActive != nil && isVIPActive() {
			res.InterruptedByVIP = true
			res.Duration = time.Since(scanStart)
			return res
		}

		vfPct, vfActive := c.GetLibraryRefreshProgress(ctx, itemType)
		schedRunning, schedPct := c.getRefreshLibraryState(ctx)

		if vfActive || schedRunning {
			sawScan = true
			pct := vfPct
			scanLabel := itemType
			if !vfActive && schedRunning {
				pct = schedPct
				scanLabel = "global"
			}
			c.setActiveScanStatus(scanLabel, pct, true)

			bucket := int(pct) / 20 * 20
			if bucket > 100 {
				bucket = 100
			}
			if lastLoggedPct == -1 || bucket > lastLoggedPct {
				log.Printf("[Emby] Active %s library refresh progress: %.1f%%", itemType, pct)
				lastLoggedPct = bucket
			}

			if lastProgressVal < 0 || pct-lastProgressVal > 0.01 || lastProgressVal-pct > 0.01 {
				lastProgressVal = pct
				lastProgressAt = time.Now()
				stalledLogged = false
			} else if !stalledLogged && stallWarnAfter > 0 && time.Since(lastProgressAt) >= stallWarnAfter {
				log.Printf("[Emby] WARNING: %s library refresh progress stalled at %.1f%% for %s (possible upstream metadata provider throttling).",
					itemType, pct, stallWarnAfter.Round(time.Second))
				stalledLogged = true
			}
		} else {
			if sawScan {
				break
			}
			if expectedDelta != 0 && beforeCount >= 0 {
				if after, err := c.GetLibraryItemCount(ctx, itemType); err == nil && countDeltaSatisfied(after) {
					if expectedDelta > 0 || sampleCheckFn == nil || sampleCheckFn(ctx) {
						res.AfterCount = after
						res.HasAfterCount = true
						res.Verified = true
						break
					}
				}
			}
			if sampleCheckFn != nil && sampleCheckFn(ctx) {
				if after, err := c.GetLibraryItemCount(ctx, itemType); err == nil {
					res.AfterCount = after
					res.HasAfterCount = true
				}
				res.Verified = true
				break
			}
			if initialIdleChecks >= maxIdleChecks {
				break
			}
			initialIdleChecks++
		}

		if !sleepOrCancel(pollInterval) {
			res.Duration = time.Since(scanStart)
			return res
		}
	}

	if isVIPActive != nil && isVIPActive() {
		res.InterruptedByVIP = true
	}
	res.Duration = time.Since(scanStart)

	if !res.HasAfterCount {
		if after, err := c.GetLibraryItemCount(ctx, itemType); err == nil {
			res.AfterCount = after
			res.HasAfterCount = true
		}
	}
	if expectedDelta == 0 ||
		(expectedDelta > 0 && beforeCount >= 0 && res.HasAfterCount && res.AfterCount > beforeCount) ||
		(expectedDelta < 0 && beforeCount >= 0 && res.HasAfterCount && res.AfterCount < beforeCount) ||
		(sampleCheckFn != nil && sampleCheckFn(ctx)) {
		res.Verified = true
	}
	return res
}

// TriggerGlobalRefresh sends POST /Library/Refresh to Emby.
func (c *Client) TriggerGlobalRefresh(ctx context.Context) error {
	if !c.IsConfigured() {
		return nil
	}
	refreshURL := fmt.Sprintf("%s/Library/Refresh", strings.TrimRight(c.cfg.EmbyURL, "/"))
	req, err := c.newRequest(ctx, http.MethodPost, refreshURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("global refresh request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("global refresh returned status %d", resp.StatusCode)
	}
	return nil
}

// WaitForScanCompletion polls Emby scheduled tasks until RefreshLibrary reaches Idle.
func (c *Client) WaitForScanCompletion(ctx context.Context, maxWait time.Duration) bool {
	if !c.IsConfigured() {
		return true
	}
	deadline := time.Now().Add(maxWait)
	lastLoggedPct := -1
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return false
		default:
		}

		req, err := c.newRequest(ctx, http.MethodGet, fmt.Sprintf("%s/ScheduledTasks", strings.TrimRight(c.cfg.EmbyURL, "/")), nil)
		if err != nil {
			return false
		}

		resp, err := c.httpClient.Do(req)
		if err != nil || resp == nil {
			time.Sleep(1 * time.Second)
			continue
		}

		var tasks []struct {
			Key                       string  `json:"Key"`
			State                     string  `json:"State"`
			CurrentProgressPercentage float64 `json:"CurrentProgressPercentage"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&tasks)
		resp.Body.Close()

		scanning := false
		for _, t := range tasks {
			if t.Key == "RefreshLibrary" && t.State == "Running" {
				scanning = true
				bucket := int(t.CurrentProgressPercentage) / 20 * 20
				if bucket > 100 {
					bucket = 100
				}
				if lastLoggedPct == -1 || bucket > lastLoggedPct {
					log.Printf("[Emby] Active media library scan progress: %.1f%%", t.CurrentProgressPercentage)
					lastLoggedPct = bucket
				}
				break
			}
		}
		if !scanning {
			return true
		}
		time.Sleep(1 * time.Second)
	}
	return false
}

// IsLibraryScanRunning reports whether RefreshLibrary is currently running in Emby.
func (c *Client) IsLibraryScanRunning(ctx context.Context) bool {
	if !c.IsConfigured() {
		return false
	}
	req, err := c.newRequest(ctx, http.MethodGet, fmt.Sprintf("%s/ScheduledTasks", strings.TrimRight(c.cfg.EmbyURL, "/")), nil)
	if err != nil {
		return false
	}
	resp, err := c.httpClient.Do(req)
	if err != nil || resp == nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false
	}

	var tasks []struct {
		Key   string `json:"Key"`
		State string `json:"State"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tasks); err == nil {
		for _, t := range tasks {
			if t.Key == "RefreshLibrary" && t.State == "Running" {
				return true
			}
		}
	}
	return false
}

// CancelRunningLibraryScan stops any active RefreshLibrary task so VIP activations proceed immediately.
func (c *Client) CancelRunningLibraryScan(ctx context.Context) (bool, error) {
	if !c.IsConfigured() {
		return false, nil
	}

	deadline := time.Now().Add(5 * time.Second)
	cancelledAny := false

	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return cancelledAny, ctx.Err()
		default:
		}

		req, err := c.newRequest(ctx, http.MethodGet, fmt.Sprintf("%s/ScheduledTasks", strings.TrimRight(c.cfg.EmbyURL, "/")), nil)
		if err != nil {
			return cancelledAny, err
		}

		resp, err := c.httpClient.Do(req)
		if err != nil || resp == nil {
			time.Sleep(200 * time.Millisecond)
			continue
		}

		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return cancelledAny, fmt.Errorf("ScheduledTasks returned status %d", resp.StatusCode)
		}

		var tasks []struct {
			ID    string `json:"Id"`
			Key   string `json:"Key"`
			State string `json:"State"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&tasks)
		resp.Body.Close()

		stillBusy := false
		for _, t := range tasks {
			if t.Key == "RefreshLibrary" {
				if t.State == "Running" {
					stillBusy = true
					log.Printf("[Emby] VIP Priority: Stopping active global media library scan (Task ID: %s)...", t.ID)
					stopURL := fmt.Sprintf("%s/ScheduledTasks/Running/%s", strings.TrimRight(c.cfg.EmbyURL, "/"), url.PathEscape(t.ID))
					if stopReq, sErr := c.newRequest(ctx, http.MethodDelete, stopURL, nil); sErr == nil {
						if stopResp, dErr := c.httpClient.Do(stopReq); dErr == nil && stopResp != nil {
							stopResp.Body.Close()
							cancelledAny = true
						}
					}
				} else if t.State == "Cancelling" {
					stillBusy = true
					cancelledAny = true
				}
				break
			}
		}

		if !stillBusy {
			if cancelledAny {
				log.Printf("[Emby] Active media library scan confirmed stopped and Idle.")
			}
			return cancelledAny, nil
		}

		time.Sleep(200 * time.Millisecond)
	}

	return cancelledAny, nil
}
