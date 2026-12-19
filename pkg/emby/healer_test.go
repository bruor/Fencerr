package emby

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dp2strm/pkg/models"
)

func TestHealerProactiveInvalidationAndActivationVerify(t *testing.T) {
	tempDir := t.TempDir()
	strmPath := filepath.Join(tempDir, "Movies", "The Thing (1982) [tmdbid=1091]", "The Thing (1982).strm")
	if err := os.MkdirAll(filepath.Dir(strmPath), 0777); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(strmPath, []byte("http://localhost:8080/play/movie/tmdb:1091"), 0666); err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	_ = os.Chtimes(strmPath, past, past)

	var mu sync.Mutex
	var refreshedIDs []string
	var mediaUpdateTypes []string

	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.1091":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{{"Id": "mv-1091", "Path": filepath.Dir(strmPath)}},
			})
		case r.URL.Path == "/Library/Media/Updated":
			body, _ := io.ReadAll(r.Body)
			var payload struct {
				Updates []struct {
					UpdateType string `json:"UpdateType"`
				} `json:"Updates"`
			}
			_ = json.Unmarshal(body, &payload)
			mu.Lock()
			for _, u := range payload.Updates {
				mediaUpdateTypes = append(mediaUpdateTypes, u.UpdateType)
			}
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Shows/ser-1/Episodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{
						"Id":                "ep-1",
						"Name":              "▶ Play Episode 1 to Load Full Series",
						"ParentIndexNumber": 1,
						"IndexNumber":       1,
						"RunTimeTicks":      int64(50_000_000), // 5s bumper residue
					},
					{
						"Id":                "ep-2",
						"Name":              "Episode 2",
						"ParentIndexNumber": 1,
						"IndexNumber":       2,
						"RunTimeTicks":      int64(2700 * 10_000_000),
					},
				},
			})
		case r.Method == http.MethodPost && len(r.URL.Path) > 8 && r.URL.Path[len(r.URL.Path)-8:] == "/Refresh":
			parts := filepath.SplitList(r.URL.Path)
			_ = parts
			mu.Lock()
			refreshedIDs = append(refreshedIDs, r.URL.Path)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockEmby.Close()

	cfg := &models.Config{
		EmbyURL:          mockEmby.URL,
		EmbyAPIKey:       "key",
		EmbyMediaPath:    tempDir,
		EmbyPlaybackHeal: true,
		EmbyHealCooldown: 10 * time.Minute,
	}
	client := NewClient(cfg)
	healer := NewHealer(client, cfg, nil, nil)

	if err := healer.InvalidateItem(context.Background(), "movie", "1091", "", "The Thing", "The Thing (1982) [tmdbid=1091]", 0, 0, strmPath); err != nil {
		t.Fatalf("InvalidateItem failed: %v", err)
	}

	info, _ := os.Stat(strmPath)
	if info.ModTime().Unix() <= past.Unix() {
		t.Errorf("expected mtime to be bumped on InvalidateItem, still %v", info.ModTime())
	}

	healer.VerifyActivationMetadata(context.Background(), "ser-1")

	mu.Lock()
	defer mu.Unlock()
	if len(mediaUpdateTypes) != 1 || mediaUpdateTypes[0] != "Modified" {
		t.Errorf("expected Modified update, got %v", mediaUpdateTypes)
	}
	if len(refreshedIDs) != 2 || refreshedIDs[0] != "/Items/mv-1091/Refresh" || refreshedIDs[1] != "/Items/ep-1/Refresh" {
		t.Errorf("unexpected refreshed paths: %v", refreshedIDs)
	}
}

func TestHealerHealthyPlaybackVsSoftHealVsCooldownVsHardPurge(t *testing.T) {
	tempDir := t.TempDir()
	strmPath := filepath.Join(tempDir, "Movies", "Matrix (1999) [tmdbid=603]", "Matrix (1999).strm")
	if err := os.MkdirAll(filepath.Dir(strmPath), 0777); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(strmPath, []byte("http://localhost:8080/play/movie/tmdb:603"), 0666); err != nil {
		t.Fatal(err)
	}

	var sessionTicks atomic.Int64
	var sessionActive atomic.Bool
	var staleMedia atomic.Bool
	var refreshCount atomic.Int32
	var deletedNotify atomic.Int32
	var createdNotify atomic.Int32
	var sessionSeenMu sync.Mutex
	var sessionSeenCh chan struct{}

	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Sessions":
			if !sessionActive.Load() {
				_ = json.NewEncoder(w).Encode([]map[string]any{})
				return
			}
			sessionSeenMu.Lock()
			if sessionSeenCh != nil {
				close(sessionSeenCh)
				sessionSeenCh = nil
			}
			sessionSeenMu.Unlock()
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Id":        "s1",
					"PlayState": map[string]any{"PositionTicks": sessionTicks.Load()},
					"NowPlayingItem": map[string]any{
						"Id":          "emby-603",
						"Name":        "The Matrix",
						"Type":        "Movie",
						"Path":        strmPath,
						"ProviderIds": map[string]string{"Tmdb": "603"},
					},
				},
			})
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.603":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{{"Id": "emby-603", "Path": filepath.Dir(strmPath)}},
			})
		case r.URL.Path == "/Items" && r.URL.Query().Get("Ids") == "emby-603":
			if staleMedia.Load() {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{
						{
							"Id":           "emby-603",
							"Name":         "The Matrix",
							"MediaSources": []map[string]any{{"Container": "mp4", "MediaStreams": []map[string]any{{"Type": "Video"}}}},
						},
					},
				})
			} else {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{
						{
							"Id":           "emby-603",
							"Name":         "The Matrix",
							"MediaSources": []map[string]any{{"Container": "matroska,webm", "MediaStreams": []map[string]any{{"Type": "Video"}}}},
						},
					},
				})
			}
		case r.URL.Path == "/Items/emby-603/Refresh":
			refreshCount.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Library/Media/Updated":
			body, _ := io.ReadAll(r.Body)
			var payload struct {
				Updates []struct {
					UpdateType string `json:"UpdateType"`
				} `json:"Updates"`
			}
			_ = json.Unmarshal(body, &payload)
			for _, u := range payload.Updates {
				if u.UpdateType == "Deleted" {
					deletedNotify.Add(1)
				} else if u.UpdateType == "Created" {
					createdNotify.Add(1)
				}
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			_ = json.NewEncoder(w).Encode([]any{})
		}
	}))
	defer mockEmby.Close()

	cfg := &models.Config{
		EmbyURL:                   mockEmby.URL,
		EmbyAPIKey:                "key",
		EmbyMediaPath:             tempDir,
		EmbyPlaybackHeal:          true,
		EmbyHealCooldown:          250 * time.Millisecond,
		EmbyHardPurgeOnRepeatFail: true,
	}

	var upstreamRefreshCalls atomic.Int32
	healer := NewHealer(
		NewClient(cfg),
		cfg,
		func(ctx context.Context, targetURL string) (int, error) { return http.StatusPartialContent, nil },
		func(ctx context.Context, ev PlaybackEvent) (bool, error) {
			upstreamRefreshCalls.Add(1)
			return true, nil
		},
	)
	healer.watchWindow = 80 * time.Millisecond
	healer.pollInterval = 15 * time.Millisecond
	healer.hardPurgeWait = 10 * time.Millisecond

	ev := PlaybackEvent{
		ItemType:     "movie",
		ItemID:       603,
		TMDBID:       "603",
		Title:        "The Matrix",
		FolderName:   "Matrix (1999) [tmdbid=603]",
		VariantKey:   "base",
		TargetURL:    "http://xc.local/movie/u/p/603.mkv",
		ContainerExt: "mkv",
		STRMPath:     strmPath,
	}

	// 1. Healthy playback >= 3s (with matroska,webm matching mkv) -> NO heal triggered
	sessionActive.Store(true)
	sessionTicks.Store(40_000_000)
	staleMedia.Store(false)
	healer.ObservePlayback(ev)
	healer.WaitIdle()
	if refreshCount.Load() != 0 {
		t.Fatalf("expected 0 refreshes on healthy playback, got %d", refreshCount.Load())
	}

	// 2. Immediate failure (0 ticks -> disappears) with container mismatch -> triggers Soft Heal
	seenCh := make(chan struct{})
	sessionSeenMu.Lock()
	sessionSeenCh = seenCh
	sessionSeenMu.Unlock()
	sessionTicks.Store(0)
	sessionActive.Store(true)
	staleMedia.Store(true)
	healer.ObservePlayback(ev)
	select {
	case <-seenCh:
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for mock /Sessions poll")
	}
	sessionActive.Store(false)
	healer.WaitIdle()
	if refreshCount.Load() != 1 || upstreamRefreshCalls.Load() != 1 {
		t.Fatalf("expected 1 Soft Heal refresh & upstream check, got refreshes=%d upstream=%d", refreshCount.Load(), upstreamRefreshCalls.Load())
	}

	// 3. Immediate repeat within 250ms cooldown -> suppressed!
	healer.ObservePlayback(ev)
	healer.WaitIdle()
	if refreshCount.Load() != 1 {
		t.Fatalf("expected cooldown to suppress repeat heal, got refreshes=%d", refreshCount.Load())
	}

	// 4. Repeat failure AFTER cooldown with EmbyHardPurgeOnRepeatFail=true -> triggers Hard Purge!
	time.Sleep(cfg.EmbyHealCooldown + 20*time.Millisecond)
	healer.ObservePlayback(ev)
	healer.WaitIdle()
	if deletedNotify.Load() != 1 || createdNotify.Load() != 1 {
		t.Fatalf("expected Hard Purge Deleted+Created notifications, got deleted=%d created=%d", deletedNotify.Load(), createdNotify.Load())
	}
	if _, err := os.Stat(strmPath); err != nil {
		t.Errorf("expected STRM file restored after hard purge: %v", err)
	}
}

func TestHealerSkipsNotifyForUnknownItemSuppressesVIPAndMatchesYearStrippedTitle(t *testing.T) {
	tempDir := t.TempDir()
	var notifyCalls atomic.Int32
	var refreshCalls atomic.Int32

	mockEmby := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") != "":
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
		case r.URL.Path == "/Items" && r.URL.Query().Get("searchTerm") != "":
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
		case r.URL.Path == "/Library/Media/Updated":
			notifyCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Sessions":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Id":        "s1",
					"PlayState": map[string]any{"PositionTicks": 45_000_000},
					"NowPlayingItem": map[string]any{
						"Id":                "ep-1",
						"Name":              "Pilot",
						"SeriesName":        "Bad Monkey",
						"Type":              "Episode",
						"ParentIndexNumber": 1,
						"IndexNumber":       1,
						"Path":              "/media/strm/TV Shows/Bad Monkey (2024) [tmdbid=130853]/Season 01/Bad Monkey (2024) - S01E01.strm",
					},
				},
			})
		case strings.HasSuffix(r.URL.Path, "/Refresh"):
			refreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			_ = json.NewEncoder(w).Encode([]any{})
		}
	}))
	defer mockEmby.Close()

	cfg := &models.Config{
		EmbyURL:          mockEmby.URL,
		EmbyAPIKey:       "key",
		EmbyMediaPath:    tempDir,
		EmbyPlaybackHeal: true,
		EmbyHealCooldown: 10 * time.Minute,
	}
	client := NewClient(cfg)
	healer := NewHealer(client, cfg, nil, nil)
	healer.watchWindow = 60 * time.Millisecond
	healer.pollInterval = 15 * time.Millisecond

	// 1. Unknown item in Emby must NOT trigger NotifyMediaUpdated (avoids root folder walk)
	if err := healer.InvalidateItem(context.Background(), "movie", "999999", "", "Missing Movie", "Missing Movie (2025) [tmdbid=999999]", 0, 0, ""); err != nil {
		t.Fatalf("InvalidateItem error: %v", err)
	}
	if notifyCalls.Load() != 0 {
		t.Fatalf("expected 0 NotifyMediaUpdated calls when item is absent in Emby, got %d", notifyCalls.Load())
	}

	// 2. matchPlaybackSession matches year-stripped title and FolderName
	sessions, _ := client.GetSessions(context.Background())
	matched, ticks := matchPlaybackSession(sessions, PlaybackEvent{
		ItemType: "series",
		Title:    "Bad Monkey (2024)",
		Season:   1,
		Episode:  1,
	})
	if !matched || ticks != 45_000_000 {
		t.Fatalf("expected year-stripped title match with 45M ticks, got matched=%v ticks=%d", matched, ticks)
	}
	matchedFolder, _ := matchPlaybackSession(sessions, PlaybackEvent{
		ItemType:   "series",
		FolderName: "Bad Monkey (2024) [tmdbid=130853]",
		Season:     1,
		Episode:    1,
	})
	if !matchedFolder {
		t.Fatalf("expected FolderName path match in matchPlaybackSession")
	}

	// 3. VIP activation skip predicate suppresses evaluateAndHeal completely
	var vipActive atomic.Bool
	vipActive.Store(true)
	var upstreamCalled atomic.Int32
	healerWithSkip := NewHealer(client, cfg, nil, func(ctx context.Context, ev PlaybackEvent) (bool, error) {
		upstreamCalled.Add(1)
		return true, nil
	})
	healerWithSkip.watchWindow = 40 * time.Millisecond
	healerWithSkip.pollInterval = 10 * time.Millisecond
	healerWithSkip.SetSkipHealFunc(func(ev PlaybackEvent) bool {
		return vipActive.Load()
	})
	healerWithSkip.ObservePlayback(PlaybackEvent{
		ItemType: "series",
		ItemID:   62570,
		Title:    "Bad Monkey (2024)",
		Season:   1,
		Episode:  1,
	})
	healerWithSkip.WaitIdle()
	if upstreamCalled.Load() != 0 || refreshCalls.Load() != 0 {
		t.Fatalf("expected VIP skip func to suppress healing, got upstream=%d refresh=%d", upstreamCalled.Load(), refreshCalls.Load())
	}
}

func TestHealerPrunesExpiredAndOverflowItemsWithoutEvictingActiveWatchers(t *testing.T) {
	h := NewHealer(nil, &models.Config{}, nil, nil)
	now := time.Now()

	h.mu.Lock()
	h.items["expired-idle"] = &healRecord{watching: false, lastSeenAt: now.Add(-healerItemTTL - time.Minute)}
	h.items["expired-watching"] = &healRecord{watching: true, lastSeenAt: now.Add(-healerItemTTL - time.Minute)}
	for i := 0; i < maxHealerTrackedItems; i++ {
		h.items[filepath.Join("item", strings.Repeat("a", 1), string(rune('0'+i%10)), time.Duration(i).String())] = &healRecord{
			watching:   false,
			lastSeenAt: now.Add(-time.Duration(maxHealerTrackedItems-i) * time.Second),
		}
	}
	h.pruneItemsLocked(now)
	_, hasExpiredIdle := h.items["expired-idle"]
	_, hasExpiredWatching := h.items["expired-watching"]
	count := len(h.items)
	h.mu.Unlock()

	if hasExpiredIdle {
		t.Errorf("expected expired idle entry to be pruned")
	}
	if !hasExpiredWatching {
		t.Errorf("expected actively watching entry to be preserved")
	}
	if count >= maxHealerTrackedItems {
		t.Errorf("expected len(h.items) < %d after prune before insert, got %d", maxHealerTrackedItems, count)
	}
}
