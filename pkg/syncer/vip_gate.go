package syncer

import (
	"context"
	"log"
	"sync"
	"time"
)

// vipGate coordinates reference-counted VIP series activations, pausing background batch
// workers and optionally interrupting/recalling active global Emby library scans.
type vipGate struct {
	mu              sync.Mutex
	cond            *sync.Cond
	active          int64
	bySeries        map[int]int
	interruptedScan bool
}

func newVIPGate() *vipGate {
	g := &vipGate{
		bySeries: make(map[int]int),
	}
	g.cond = sync.NewCond(&g.mu)
	return g
}

func (g *vipGate) begin(
	ctx context.Context,
	seriesID int,
	cancelScan func(context.Context) (bool, error),
	recallScan func(context.Context),
) func() {
	g.mu.Lock()
	g.active++
	if g.bySeries == nil {
		g.bySeries = make(map[int]int)
	}
	g.bySeries[seriesID]++
	activeCount := g.active
	g.mu.Unlock()

	log.Printf("[VIP Activation] VIP lock acquired for Series ID %d (active: %d). Pausing background batch workers...", seriesID, activeCount)
	if cancelScan != nil {
		if cancelled, _ := cancelScan(ctx); cancelled {
			g.mu.Lock()
			g.interruptedScan = true
			g.mu.Unlock()
		}
	}

	return func() {
		g.mu.Lock()
		g.active--
		if g.active < 0 {
			g.active = 0
		}
		if g.bySeries != nil {
			g.bySeries[seriesID]--
			if g.bySeries[seriesID] <= 0 {
				delete(g.bySeries, seriesID)
			}
		}
		remaining := g.active
		shouldRecallScan := false
		if remaining == 0 {
			shouldRecallScan = g.interruptedScan
			g.interruptedScan = false
		}
		g.mu.Unlock()

		if remaining == 0 {
			if shouldRecallScan && recallScan != nil {
				log.Println("[VIP Activation] Recalling interrupted Emby library scan before resuming background workers...")
				recallScan(ctx)
				time.Sleep(2 * time.Second)
			}
			g.mu.Lock()
			g.cond.Broadcast()
			g.mu.Unlock()
			log.Println("[VIP Activation] All VIP series activations completed. Resuming background workers.")
		} else {
			log.Printf("[VIP Activation] VIP activation for Series ID %d completed (%d still active).", seriesID, remaining)
		}
	}
}

func (g *vipGate) wait(ctx context.Context) {
	stop := context.AfterFunc(ctx, func() {
		g.mu.Lock()
		g.cond.Broadcast()
		g.mu.Unlock()
	})
	defer stop()

	g.mu.Lock()
	defer g.mu.Unlock()
	for g.active > 0 && ctx.Err() == nil {
		g.cond.Wait()
	}
}

func (g *vipGate) isActive() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.active > 0
}

func (g *vipGate) isSeriesActive(seriesID int) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.bySeries[seriesID] > 0
}
