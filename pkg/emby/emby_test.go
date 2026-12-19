package emby

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dp2strm/pkg/models"
)

func TestEmbyDiscoveryAndTargetedRefresh(t *testing.T) {
	scanState := "Running"
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := r.Header.Get("X-Emby-Token")
		if token != "test_api_key" {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}

		switch r.URL.Path {
		case "/Library/VirtualFolders":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name":           "TV shows",
					"CollectionType": "tvshows",
					"ItemId":         "3",
					"Locations":      []string{"/media/strm/TV Shows"},
					"LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				},
				{
					"Name":           "Movies",
					"CollectionType": "movies",
					"ItemId":         "4",
					"Locations":      []string{"/media/strm/Movies"},
					"LibraryOptions": map[string]any{"EnableRealtimeMonitor": false},
				},
			})
		case "/Items":
			w.Header().Set("Content-Type", "application/json")
			pID := r.URL.Query().Get("AnyProviderIdEquals")
			switch pID {
			case "tmdb.254528":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{{"Id": "49", "Name": "The Hawk", "Path": "/media/strm/TV Shows/The Hawk (2026) [tmdbid=254528]"}},
				})
			case "imdb.tt31038430":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{{"Id": "5", "Name": "The Hunting Wives", "Path": "/media/strm/TV Shows/The Hunting Wives (2025) [imdbid=tt31038430]"}},
				})
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"Items": []map[string]any{}})
			}
		case "/Sessions":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Id":         "sess-1",
					"Client":     "Emby Web",
					"DeviceName": "Chrome",
					"PlayState":  map[string]any{"PositionTicks": 50000000},
					"NowPlayingItem": map[string]any{
						"Id":                "100",
						"Name":              "Episode 1",
						"SeriesId":          "49",
						"SeriesName":        "The Hawk",
						"Type":              "Episode",
						"IndexNumber":       1,
						"ParentIndexNumber": 1,
						"ProviderIds":       map[string]string{"Tmdb": "254528"},
					},
				},
			})
		case "/ScheduledTasks":
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Id":                        "task-12345",
					"Key":                       "RefreshLibrary",
					"State":                     scanState,
					"CurrentProgressPercentage": 45.0,
				},
			})
		case "/ScheduledTasks/Running/task-12345":
			if r.Method == http.MethodDelete {
				scanState = "Idle"
				w.WriteHeader(http.StatusNoContent)
				return
			}
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		case "/Items/49/Refresh":
			if r.Method == http.MethodPost {
				w.WriteHeader(http.StatusNoContent)
				return
			}
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockServer.Close()

	cfg := &models.Config{
		EmbyURL:    mockServer.URL,
		EmbyAPIKey: "test_api_key",
	}
	client := NewClient(cfg)
	ctx := context.Background()

	if err := client.DiscoverLibraries(ctx); err != nil {
		t.Fatalf("DiscoverLibraries failed: %v", err)
	}
	if !client.HasRealtimeMonitor("series") {
		t.Errorf("Expected TV RealtimeMonitor=true")
	}
	if client.HasRealtimeMonitor("movie") {
		t.Errorf("Expected Movies RealtimeMonitor=false")
	}

	id, err := client.FindSeriesItemID(ctx, "254528", "", "The Hawk")
	if err != nil || id != "49" {
		t.Fatalf("Expected Series ID '49', got %q, err: %v", id, err)
	}

	id2, err := client.FindSeriesItemID(ctx, "", "tt31038430", "The Hunting Wives")
	if err != nil || id2 != "5" {
		t.Fatalf("Expected Series ID '5', got %q, err: %v", id2, err)
	}

	if err := client.RefreshItemByID(ctx, "49"); err != nil {
		t.Errorf("RefreshItemByID failed: %v", err)
	}
	if _, err := client.CancelRunningLibraryScan(ctx); err != nil {
		t.Errorf("CancelRunningLibraryScan failed: %v", err)
	}
	if !client.HasActivePlayback(ctx) {
		t.Errorf("Expected HasActivePlayback to return true")
	}
	if !client.IsSeriesPlaying(ctx, "254528", "", "The Hawk") {
		t.Errorf("Expected IsSeriesPlaying to return true for TMDB 254528")
	}
	if !client.WaitForPlaybackSession(ctx, "254528", "", "The Hawk", 1*time.Second) {
		t.Errorf("Expected WaitForPlaybackSession to return true")
	}
	if client.IsSeriesPlaying(ctx, "999999", "", "Nonexistent") {
		t.Errorf("Expected IsSeriesPlaying to return false for nonexistent show")
	}
}

func TestWaitForScanCompletion(t *testing.T) {
	step := 0
	progresses := []float64{5.0, 25.0, 85.0}

	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ScheduledTasks":
			w.Header().Set("Content-Type", "application/json")
			if step < len(progresses) {
				pct := progresses[step]
				step++
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{"Id": "task-12345", "Key": "RefreshLibrary", "State": "Running", "CurrentProgressPercentage": pct},
				})
			} else {
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{"Id": "task-12345", "Key": "RefreshLibrary", "State": "Idle", "CurrentProgressPercentage": 0.0},
				})
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockServer.Close()

	client := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "test_key"})
	if !client.WaitForScanCompletion(context.Background(), 10*time.Second) {
		t.Errorf("Expected WaitForScanCompletion to return true")
	}
}

func TestFindSeriesItemIDDisambiguation(t *testing.T) {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name":           "TV shows",
					"CollectionType": "tvshows",
					"ItemId":         "103",
					"Locations":      []string{"/media/strm/TV Shows", "/mnt/data/TV Shows"},
					"LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				},
			})
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.90521":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "38845669", "Name": "Love Island USA", "Path": "/mnt/data/TV Shows/Love Island USA"},
					{"Id": "41244834", "Name": "Love Island USA", "Path": "/media/strm/TV Shows/Love Island USA (2019) [tmdbid=90521]"},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockServer.Close()

	client := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "test_key"})
	ctx := context.Background()
	_ = client.DiscoverLibraries(ctx)

	if id, err := client.FindSeriesItemID(ctx, "90521", "", "Love Island USA"); err != nil || id != "41244834" {
		t.Errorf("Expected auto-discovered STRM ID 41244834, got %q, err %v", id, err)
	}
	if id, err := client.FindSeriesItemID(ctx, "90521", "", "Love Island USA", "Love Island USA (2019) [tmdbid=90521]"); err != nil || id != "41244834" {
		t.Errorf("Expected STRM series ID 41244834, got %q, err %v", id, err)
	}
	if id, err := client.FindSeriesItemID(ctx, "90521", "", "Love Island USA", "Love Island USA"); err != nil || id != "38845669" {
		t.Errorf("Expected local media series ID 38845669, got %q, err %v", id, err)
	}
}

func TestWaitForSeriesEpisodesIndexed(t *testing.T) {
	pollCount := 0
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/ScheduledTasks":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
		case strings.HasPrefix(r.URL.Path, "/Shows/41244834/Episodes"):
			pollCount++
			if pollCount == 1 {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"TotalRecordCount": 1,
					"Items": []map[string]any{
						{"IndexNumber": 1, "ParentIndexNumber": 1, "Name": "▶ Play Episode 1 to Load Full Series"},
					},
				})
			} else {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"TotalRecordCount": 10,
					"Items": []map[string]any{
						{"IndexNumber": 1, "ParentIndexNumber": 1, "Name": "Episode 1"},
						{"IndexNumber": 2, "ParentIndexNumber": 1, "Name": "Episode 2"},
					},
				})
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockServer.Close()

	client := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "test_key"})
	count, confirmed := client.WaitForSeriesEpisodesIndexed(context.Background(), "41244834", 2, 5*time.Second)
	if !confirmed || count != 10 {
		t.Fatalf("Expected confirmed=true and count=10, got confirmed=%v count=%d", confirmed, count)
	}
}

func TestScanVsRefreshQueryParamsAndLibraryRefreshProgress(t *testing.T) {
	var scanQuery, refreshQuery string
	var tvProgress *float64

	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/Library/VirtualFolders":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name":            "TV shows",
					"CollectionType":  "tvshows",
					"ItemId":          "70525",
					"Locations":       []string{"/media/strm/TV Shows"},
					"RefreshProgress": tvProgress,
				},
			})
		case "/Items/1213552/Refresh":
			q := r.URL.RawQuery
			if r.URL.Query().Get("MetadataRefreshMode") == "Default" {
				scanQuery = q
			} else {
				refreshQuery = q
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockServer.Close()

	client := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "test_key"})
	ctx := context.Background()

	if err := client.ScanItemByID(ctx, "1213552"); err != nil {
		t.Fatalf("ScanItemByID failed: %v", err)
	}
	if !strings.Contains(scanQuery, "Recursive=true") ||
		!strings.Contains(scanQuery, "MetadataRefreshMode=Default") ||
		!strings.Contains(scanQuery, "ReplaceAllMetadata=false") {
		t.Fatalf("unexpected ScanItemByID query: %q", scanQuery)
	}

	if err := client.RefreshItemByID(ctx, "1213552"); err != nil {
		t.Fatalf("RefreshItemByID failed: %v", err)
	}
	if !strings.Contains(refreshQuery, "Recursive=false") ||
		!strings.Contains(refreshQuery, "MetadataRefreshMode=FullRefresh") ||
		!strings.Contains(refreshQuery, "ReplaceAllMetadata=true") {
		t.Fatalf("unexpected RefreshItemByID query: %q", refreshQuery)
	}

	if pct, active := client.GetLibraryRefreshProgress(ctx, "series"); active || pct != 0 {
		t.Fatalf("expected inactive refresh when nil, got active=%v pct=%v", active, pct)
	}

	p := 91.78
	tvProgress = &p
	if pct, active := client.GetLibraryRefreshProgress(ctx, "series"); !active || pct != 91.78 {
		t.Fatalf("expected active=true pct=91.78, got active=%v pct=%v", active, pct)
	}

	done := 100.0
	tvProgress = &done
	if pct, active := client.GetLibraryRefreshProgress(ctx, "series"); active || pct != 0 {
		t.Fatalf("expected inactive refresh at 100%%, got active=%v pct=%v", active, pct)
	}

	zero := 0.0
	tvProgress = &zero
	if pct, active := client.GetLibraryRefreshProgress(ctx, "series"); !active || pct != 0 {
		t.Fatalf("expected active=true at 0%%, got active=%v pct=%v", active, pct)
	}
}

func TestSyncSystemConfigurationPreservesUnknownFields(t *testing.T) {
	var postCount atomic.Int32
	var postedBody map[string]any
	var mu sync.Mutex
	currentDelay := 90

	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/System/Configuration" {
			http.NotFound(w, r)
			return
		}
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`{
				"LibraryMonitorDelaySeconds": ` + map[bool]string{true: "10", false: "90"}[currentDelay == 10] + `,
				"EnableHttps": true,
				"MaxLibraryDatabaseConnections": 5,
				"LargePrecisionNumber": 9007199254740993,
				"CustomNested": {"Keep": "exact"}
			}`))
			return
		}
		if r.Method == http.MethodPost {
			postCount.Add(1)
			raw, _ := io.ReadAll(r.Body)
			dec := json.NewDecoder(strings.NewReader(string(raw)))
			dec.UseNumber()
			var parsed map[string]any
			if err := dec.Decode(&parsed); err != nil {
				t.Fatalf("failed to decode POST body: %v", err)
			}
			mu.Lock()
			postedBody = parsed
			if v, ok := parsed["LibraryMonitorDelaySeconds"].(json.Number); ok {
				if n, err := v.Int64(); err == nil {
					currentDelay = int(n)
				}
			}
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}))
	defer mockServer.Close()

	ctx := context.Background()
	// 1. Default EmbyMonitorDelaySeconds=0 -> read-only, 0 POSTs
	cfgRead := &models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k", EmbyMonitorDelaySeconds: 0}
	clientRead := NewClient(cfgRead)
	if err := clientRead.SyncSystemConfiguration(ctx); err != nil {
		t.Fatalf("SyncSystemConfiguration read-only failed: %v", err)
	}
	if postCount.Load() != 0 || clientRead.GetMonitorDelay() != 90*time.Second {
		t.Fatalf("expected 0 POSTs and 90s delay, got posts=%d delay=%v", postCount.Load(), clientRead.GetMonitorDelay())
	}

	// 2. Opt-in EmbyMonitorDelaySeconds=10 -> updates LibraryMonitorDelaySeconds while preserving unknown fields & large numbers
	cfgWrite := &models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k", EmbyMonitorDelaySeconds: 10}
	clientWrite := NewClient(cfgWrite)
	if err := clientWrite.SyncSystemConfiguration(ctx); err != nil {
		t.Fatalf("SyncSystemConfiguration write failed: %v", err)
	}
	if postCount.Load() != 1 || clientWrite.GetMonitorDelay() != 10*time.Second {
		t.Fatalf("expected 1 POST and 10s delay, got posts=%d delay=%v", postCount.Load(), clientWrite.GetMonitorDelay())
	}
	mu.Lock()
	if postedBody["EnableHttps"] != true {
		t.Errorf("lost EnableHttps field in POST payload: %+v", postedBody)
	}
	if num, ok := postedBody["LargePrecisionNumber"].(json.Number); !ok || num.String() != "9007199254740993" {
		t.Errorf("expected exact json.Number 9007199254740993 preserved, got %v (%T)", postedBody["LargePrecisionNumber"], postedBody["LargePrecisionNumber"])
	}
	mu.Unlock()

	// 3. Idempotent re-run when already 10 -> 0 additional POSTs
	if err := clientWrite.SyncSystemConfiguration(ctx); err != nil {
		t.Fatalf("SyncSystemConfiguration second call failed: %v", err)
	}
	if postCount.Load() != 1 {
		t.Fatalf("expected idempotent re-run to make 0 extra POSTs, got total=%d", postCount.Load())
	}

	// 4. Restoring Emby default via =default (EmbyMonitorDelaySeconds=90) -> writes 90 back while preserving fields
	cfgRestore := &models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k", EmbyMonitorDelaySeconds: models.EmbyServerDefaultMonitorDelaySeconds}
	clientRestore := NewClient(cfgRestore)
	if err := clientRestore.SyncSystemConfiguration(ctx); err != nil {
		t.Fatalf("SyncSystemConfiguration restore default failed: %v", err)
	}
	if postCount.Load() != 2 || clientRestore.GetMonitorDelay() != 90*time.Second {
		t.Fatalf("expected 2nd POST restoring 90s delay, got posts=%d delay=%v", postCount.Load(), clientRestore.GetMonitorDelay())
	}
	mu.Lock()
	if gotDelay, ok := postedBody["LibraryMonitorDelaySeconds"].(json.Number); !ok || gotDelay.String() != "90" {
		t.Errorf("expected LibraryMonitorDelaySeconds restored to 90, got %v", postedBody["LibraryMonitorDelaySeconds"])
	}
	if postedBody["EnableHttps"] != true {
		t.Errorf("lost EnableHttps on restore POST: %+v", postedBody)
	}
	mu.Unlock()
}

func TestGetLibraryItemCountAndTriggerLibraryRefresh(t *testing.T) {
	var globalRefreshCalls, movieLibRefreshCalls, tvLibRefreshCalls atomic.Int32

	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name": "Movies", "CollectionType": "movies", "ItemId": "45715",
					"Locations":      []string{"/media/strm/Movies"},
					"LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				},
				{
					"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525",
					"Locations":      []string{"/media/strm/TV Shows"},
					"LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				},
			})
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		case r.URL.Path == "/Items":
			if r.URL.Query().Get("ParentId") == "45715" && r.URL.Query().Get("IncludeItemTypes") == "Movie" {
				_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 82109})
				return
			}
			if r.URL.Query().Get("ParentId") == "70525" && r.URL.Query().Get("IncludeItemTypes") == "Series" {
				_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 27119})
				return
			}
			http.NotFound(w, r)
		case r.URL.Path == "/Items/45715/Refresh":
			movieLibRefreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Items/70525/Refresh":
			tvLibRefreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Library/Refresh":
			globalRefreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockServer.Close()

	ctx := context.Background()
	client := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k"})
	if err := client.DiscoverLibraries(ctx); err != nil {
		t.Fatalf("DiscoverLibraries failed: %v", err)
	}
	if snap := client.StatusSnapshot(); snap["movies_indexed_count"] != 82109 || snap["tv_indexed_count"] != 27119 || snap["monitor_delay_seconds"] != 10 {
		t.Fatalf("unexpected StatusSnapshot: %+v", snap)
	}
	if err := client.TriggerLibraryRefresh(ctx, "movie"); err != nil {
		t.Fatalf("TriggerLibraryRefresh movie failed: %v", err)
	}
	if err := client.TriggerLibraryRefresh(ctx, "series"); err != nil {
		t.Fatalf("TriggerLibraryRefresh series failed: %v", err)
	}
	if movieLibRefreshCalls.Load() != 1 || tvLibRefreshCalls.Load() != 1 || globalRefreshCalls.Load() != 0 {
		t.Fatalf("expected single-library refreshes only (m=%d tv=%d global=%d)",
			movieLibRefreshCalls.Load(), tvLibRefreshCalls.Load(), globalRefreshCalls.Load())
	}

	// Undiscovered client with empty library ID falls back to TriggerGlobalRefresh
	undiscovered := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k"})
	if err := undiscovered.TriggerLibraryRefresh(ctx, "movie"); err != nil {
		t.Fatalf("undiscovered fallback TriggerLibraryRefresh failed: %v", err)
	}
	if globalRefreshCalls.Load() != 1 {
		t.Fatalf("expected 1 global fallback call when library ID unknown, got %d", globalRefreshCalls.Load())
	}
}

func TestWaitForLibraryBatchSyncModes(t *testing.T) {
	var rtmEnabled atomic.Bool
	var moviesCount atomic.Int32
	var tvCount atomic.Int32
	var movieRefreshPct atomic.Int64 // stored as pct*100; -1 means null
	var movieRefreshCalls, tvRefreshCalls, globalRefreshCalls atomic.Int32
	var simulateSilentRTM atomic.Bool

	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			var mProg any = nil
			if p := movieRefreshPct.Load(); p >= 0 {
				mProg = float64(p) / 100.0
			}
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name": "Movies", "CollectionType": "movies", "ItemId": "45715",
					"Locations":       []string{"/media/strm/Movies"},
					"LibraryOptions":  map[string]any{"EnableRealtimeMonitor": rtmEnabled.Load()},
					"RefreshProgress": mProg,
				},
				{
					"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525",
					"Locations":      []string{"/media/strm/TV Shows"},
					"LibraryOptions": map[string]any{"EnableRealtimeMonitor": rtmEnabled.Load()},
				},
			})
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		case r.URL.Path == "/ScheduledTasks":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
		case r.URL.Path == "/Items":
			if r.URL.Query().Get("ParentId") == "45715" {
				_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": moviesCount.Load()})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": tvCount.Load()})
		case r.URL.Path == "/Items/45715/Refresh":
			movieRefreshCalls.Add(1)
			moviesCount.Store(150)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Items/70525/Refresh":
			tvRefreshCalls.Add(1)
			tvCount.Store(75)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Library/Refresh":
			globalRefreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
		if simulateSilentRTM.Load() && movieRefreshCalls.Load() == 0 {
			movieRefreshPct.Store(-1)
		}
	}))
	defer mockServer.Close()

	ctx := context.Background()

	// 1. RTM ON: normal pickup & completion without TriggerLibraryRefresh
	rtmEnabled.Store(true)
	simulateSilentRTM.Store(false)
	moviesCount.Store(100)
	movieRefreshPct.Store(2500) // 25.00%
	c1 := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k"})
	c1.SetTestTimings(10*time.Millisecond, 35*time.Millisecond, 200*time.Millisecond)
	c1.SetTestMonitorDelay(0)
	_ = c1.DiscoverLibraries(ctx)
	go func() {
		time.Sleep(35 * time.Millisecond)
		moviesCount.Store(150)
		movieRefreshPct.Store(-1)
	}()
	res1 := c1.WaitForLibraryBatchSync(ctx, "movie", 100, 50, nil, nil)
	if !res1.UsedRealtime || res1.FallbackScan || !res1.Verified || res1.AfterCount != 150 {
		t.Fatalf("expected RTM mode verified without fallback, got %+v", res1)
	}
	if movieRefreshCalls.Load() != 0 || globalRefreshCalls.Load() != 0 {
		t.Fatalf("expected 0 explicit refresh calls during normal RTM pickup, got movie=%d global=%d",
			movieRefreshCalls.Load(), globalRefreshCalls.Load())
	}

	// 2. RTM ON with silent inotify -> auto-falls back to targeted library refresh
	moviesCount.Store(100)
	movieRefreshPct.Store(-1)
	simulateSilentRTM.Store(true)
	c2 := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k"})
	c2.SetTestTimings(10*time.Millisecond, 35*time.Millisecond, 200*time.Millisecond)
	c2.SetTestMonitorDelay(0)
	_ = c2.DiscoverLibraries(ctx)
	res2 := c2.WaitForLibraryBatchSync(ctx, "movie", 100, 50, nil, nil)
	if !res2.UsedRealtime || !res2.FallbackScan || !res2.Verified || res2.AfterCount != 150 {
		t.Fatalf("expected RTM silent fallback to targeted refresh, got %+v", res2)
	}
	if movieRefreshCalls.Load() != 1 || globalRefreshCalls.Load() != 0 {
		t.Fatalf("expected 1 targeted movie library fallback call and 0 global calls, got movie=%d global=%d",
			movieRefreshCalls.Load(), globalRefreshCalls.Load())
	}

	// 3. RTM OFF -> immediately triggers single-library refresh
	rtmEnabled.Store(false)
	simulateSilentRTM.Store(false)
	tvCount.Store(50)
	c3 := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k"})
	c3.SetTestTimings(10*time.Millisecond, 35*time.Millisecond, 200*time.Millisecond)
	_ = c3.DiscoverLibraries(ctx)
	res3 := c3.WaitForLibraryBatchSync(ctx, "series", 50, 25, nil, nil)
	if res3.UsedRealtime || !res3.Verified || res3.AfterCount != 75 || tvRefreshCalls.Load() != 1 || globalRefreshCalls.Load() != 0 {
		t.Fatalf("expected RTM-off targeted TV refresh verified, got res=%+v tvCalls=%d globalCalls=%d",
			res3, tvRefreshCalls.Load(), globalRefreshCalls.Load())
	}
}

func TestWaitForSeriesEpisodesIndexedHoldsBehindActiveLibraryRefresh(t *testing.T) {
	var bgActive atomic.Bool
	bgActive.Store(true)
	var nudged atomic.Bool
	var epsReady atomic.Bool

	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/ScheduledTasks":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
		case r.URL.Path == "/Library/VirtualFolders":
			var prog *float64
			if bgActive.Load() {
				p := 65.0
				prog = &p
			}
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525",
					"Locations":       []string{"/media/strm/TV Shows"},
					"RefreshProgress": prog,
				},
			})
		case r.URL.Path == "/Items/1213552/Refresh":
			nudged.Store(true)
			epsReady.Store(true)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Shows/1213552/Episodes":
			if epsReady.Load() {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"TotalRecordCount": 13,
					"Items": []map[string]any{
						{"IndexNumber": 1, "ParentIndexNumber": 1, "Name": "Episode 1"},
						{"IndexNumber": 2, "ParentIndexNumber": 1, "Name": "Episode 2"},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"TotalRecordCount": 1,
				"Items": []map[string]any{
					{"IndexNumber": 1, "ParentIndexNumber": 1, "Name": "▶ Play Episode 1 to Load Full Series"},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockServer.Close()

	client := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k"})
	client.SetTestTimings(15*time.Millisecond, 20*time.Millisecond, 200*time.Millisecond)
	client.SetTestMonitorDelay(0)

	go func() {
		// Clear the blocking TV scan AFTER the base maxWait (80ms) has already elapsed!
		time.Sleep(130 * time.Millisecond)
		bgActive.Store(false)
	}()

	count, confirmed := client.WaitForSeriesEpisodesIndexed(context.Background(), "1213552", 2, 80*time.Millisecond)
	if !confirmed || count != 13 || !nudged.Load() {
		t.Fatalf("expected WaitForSeriesEpisodesIndexed to extend past base maxWait, nudge after bg clear, and confirm 13 eps; got confirmed=%v count=%d nudged=%v",
			confirmed, count, nudged.Load())
	}
}

func TestIsSeriesPlayingTargetAndWaitMinEpisodesBehavior(t *testing.T) {
	epPollCount := 0
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/Sessions":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Id": "s1",
					"NowPlayingItem": map[string]any{
						"Id":                "1999550",
						"Name":              "▶ Play Episode 1 to Load Full Series",
						"SeriesId":          "1213552",
						"SeriesName":        "Bad Monkey",
						"Path":              "/media/strm/TV Shows/Bad Monkey (2024) [tmdbid=130853]/Season 01/Bad Monkey (2024) - S01E01.strm",
						"IndexNumber":       1,
						"ParentIndexNumber": 1,
						"ProviderIds":       map[string]string{"Tvdb": "8604945"},
					},
				},
			})
		case "/ScheduledTasks":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
		case "/Shows/1213552/Episodes":
			epPollCount++
			if epPollCount == 1 {
				// S01E01 title already refreshed, but S01E02+ not yet indexed (count=1)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"TotalRecordCount": 1,
					"Items": []map[string]any{
						{"IndexNumber": 1, "ParentIndexNumber": 1, "Name": "The Floating-Human-Body-Parts Capital of America"},
					},
				})
			} else {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"TotalRecordCount": 13,
					"Items": []map[string]any{
						{"IndexNumber": 1, "ParentIndexNumber": 1, "Name": "The Floating-Human-Body-Parts Capital of America"},
						{"IndexNumber": 2, "ParentIndexNumber": 1, "Name": "A Hundred Bucks Says You Won’t"},
					},
				})
			}
		case "/Shows/single-ep/Episodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"TotalRecordCount": 1,
				"Items": []map[string]any{
					{"IndexNumber": 1, "ParentIndexNumber": 1, "Name": "Pilot"},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockServer.Close()

	client := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "test_key"})
	ctx := context.Background()

	// Matches by Emby SeriesId
	if !client.IsSeriesPlayingTarget(ctx, "1213552", "", "", "", "") {
		t.Errorf("expected IsSeriesPlayingTarget to match by SeriesId")
	}
	// Matches by folder name in Path
	if !client.IsSeriesPlayingTarget(ctx, "", "", "", "", "Bad Monkey (2024) [tmdbid=130853]") {
		t.Errorf("expected IsSeriesPlayingTarget to match by folderName in Path")
	}
	// Matches year-stripped title ("Bad Monkey (2024)" -> "Bad Monkey")
	if !client.IsSeriesPlayingTarget(ctx, "", "130853", "", "Bad Monkey (2024)", "") {
		t.Errorf("expected IsSeriesPlayingTarget to match year-stripped SeriesName")
	}

	// minEpisodes=2 must NOT return early on poll 1 even though S01E01 title is no longer placeholder
	count, confirmed := client.WaitForSeriesEpisodesIndexed(ctx, "1213552", 2, 4*time.Second)
	if !confirmed || count != 13 || epPollCount < 2 {
		t.Fatalf("expected minEpisodes=2 to wait for 2+ episodes (polls>=2, count=13), got confirmed=%v count=%d polls=%d", confirmed, count, epPollCount)
	}

	// minEpisodes=1 CAN return immediately for single-episode series
	count1, confirmed1 := client.WaitForSeriesEpisodesIndexed(ctx, "single-ep", 1, 2*time.Second)
	if !confirmed1 || count1 != 1 {
		t.Fatalf("expected minEpisodes=1 to confirm 1-episode show, got confirmed=%v count=%d", confirmed1, count1)
	}
}

func TestHasItemAtFolderRejectsLegacyFolderFallback(t *testing.T) {
	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name": "Movies", "CollectionType": "movies", "ItemId": "45715",
					"Locations":      []string{"/media/strm/Movies"},
					"LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				},
			})
		case r.URL.Path == "/Items" && r.URL.Query().Get("Limit") == "0":
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 1})
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.1323010":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{
						"Id":   "mv-legacy",
						"Name": "Paradise Records",
						"Path": "/media/strm/Movies/Paradise Records (2025)/Paradise Records (2025).strm",
					},
				},
			})
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.9999999":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{
						"Id":   "mv-new",
						"Name": "New Movie",
						"Path": "/media/strm/Movies/New Movie (2025) [tmdbid=9999999]/New Movie (2025).strm",
					},
				},
			})
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.555555":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{
						"Id":   "tv-new",
						"Name": "New Show",
						"Path": "/media/strm/TV Shards/04/New Show (2025) [tmdbid=555555]",
					},
				},
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"Items": []any{}})
		}
	}))
	defer mockServer.Close()

	client := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k"})
	ctx := context.Background()
	if err := client.DiscoverLibraries(ctx); err != nil {
		t.Fatalf("DiscoverLibraries failed: %v", err)
	}

	if client.HasItemAtFolder(ctx, "movie", "1323010", "", "Paradise Records (2025)", "Paradise Records (2025) [tmdbid=1323010]") {
		t.Fatalf("expected HasItemAtFolder to return false when Emby only has legacy non-tmdbid folder")
	}
	if !client.HasItemAtFolder(ctx, "movie", "9999999", "", "New Movie (2025)", "New Movie (2025) [tmdbid=9999999]") {
		t.Fatalf("expected HasItemAtFolder to return true when Movie .strm parent folder matches")
	}
	if !client.HasItemAtFolder(ctx, "series", "555555", "", "New Show (2025)", "New Show (2025) [tmdbid=555555]") {
		t.Fatalf("expected HasItemAtFolder to return true when Series folder path matches")
	}
}

func TestWaitForLibraryBatchSyncMonitorDelayGuardsSampleEarlyExit(t *testing.T) {
	var movieRefreshCalls, tvRefreshCalls atomic.Int32
	var sampleChecks atomic.Int32

	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name": "Movies", "CollectionType": "movies", "ItemId": "45715",
					"Locations":      []string{"/media/strm/Movies"},
					"LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				},
				{
					"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525",
					"Locations":      []string{"/media/strm/TV Shows"},
					"LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				},
			})
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		case r.URL.Path == "/ScheduledTasks":
			_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
		case r.URL.Path == "/Items":
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 100})
		case r.URL.Path == "/Items/45715/Refresh":
			movieRefreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Items/70525/Refresh":
			tvRefreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockServer.Close()

	ctx := context.Background()
	client := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k"})
	client.SetTestTimings(10*time.Millisecond, 100*time.Millisecond, 500*time.Millisecond)
	client.SetTestMonitorDelay(60 * time.Millisecond)
	if err := client.DiscoverLibraries(ctx); err != nil {
		t.Fatalf("DiscoverLibraries failed: %v", err)
	}

	// (a) sampleCheckFn returning true immediately must NOT short-circuit before monitorDelay (60ms)
	startA := time.Now()
	resA := client.WaitForLibraryBatchSync(ctx, "movie", 100, 1, func(cctx context.Context) bool {
		sampleChecks.Add(1)
		if time.Since(startA) < 55*time.Millisecond {
			t.Errorf("sampleCheckFn called too early before monitorDelay: elapsed=%v", time.Since(startA))
		}
		return true
	}, nil)
	if !resA.Verified || resA.FallbackScan || resA.Duration < 55*time.Millisecond || movieRefreshCalls.Load() != 0 {
		t.Fatalf("expected RTM WaitForLibraryBatchSync to respect monitorDelay and avoid fallback, got %+v calls=%d", resA, movieRefreshCalls.Load())
	}
	if sampleChecks.Load() == 0 {
		t.Fatalf("expected sampleCheckFn to run after monitorDelay")
	}

	// (b) Episode-only RTM batch with expectedNew=0 and sampleCheckFn completes cleanly without library fallback refresh
	sampleChecks.Store(0)
	resB := client.WaitForLibraryBatchSync(ctx, "series", 100, 0, func(cctx context.Context) bool {
		return sampleChecks.Add(1) >= 2
	}, nil)
	if !resB.UsedRealtime || resB.FallbackScan || !resB.Verified || tvRefreshCalls.Load() != 0 {
		t.Fatalf("expected episode-only RTM batch (expectedNew=0) to complete via sampleCheckFn without library refresh, got %+v tvCalls=%d", resB, tvRefreshCalls.Load())
	}
}

func TestRefreshStaleActivationPlaceholdersSeasonScoped(t *testing.T) {
	var sawSeasonQuery string
	var refreshedIDs []string
	var mu sync.Mutex

	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Shows/ser-1/Episodes":
			sawSeasonQuery = r.URL.RawQuery
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "ep-ok", "ParentIndexNumber": 1, "IndexNumber": 1, "Name": "Activated", "Overview": "Real episode overview", "RunTimeTicks": int64(2400 * 10_000_000)},
					{"Id": "ep-title", "ParentIndexNumber": 1, "IndexNumber": 2, "Name": "▶ Play Episode 1 to Load Full Series", "Overview": "Real"},
					{"Id": "ep-overview", "ParentIndexNumber": 1, "IndexNumber": 3, "Name": "Pilot", "Overview": "Press Play to start watching 'Test'. Episode 1 will begin right away, and all remaining seasons and episodes will automatically appear in your library within moments."},
				},
			})
		case r.URL.Path == "/Shows/ser-bumper/Episodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{"Id": "ep-bumper", "ParentIndexNumber": 1, "IndexNumber": 1, "Name": "Pilot", "Overview": "Real", "RunTimeTicks": int64(50_000_000)},
				},
			})
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/Items/") && strings.HasSuffix(r.URL.Path, "/Refresh"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/Items/"), "/Refresh")
			mu.Lock()
			refreshedIDs = append(refreshedIDs, id)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockServer.Close()

	client := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k"})
	ctx := context.Background()

	// forceS01E01=false skips healthy "Activated" S01E01 while refreshing stale title and stale overview
	cnt, err := client.RefreshStaleActivationPlaceholders(ctx, "ser-1", false)
	if err != nil {
		t.Fatalf("RefreshStaleActivationPlaceholders failed: %v", err)
	}
	if !strings.Contains(sawSeasonQuery, "Season=1") {
		t.Fatalf("expected Season=1 query param, got %q", sawSeasonQuery)
	}
	if cnt != 2 {
		t.Fatalf("expected 2 refreshed items (title + overview placeholders, skipping 'Activated'), got %d (%v)", cnt, refreshedIDs)
	}
	mu.Lock()
	got1 := strings.Join(refreshedIDs, ",")
	refreshedIDs = nil
	mu.Unlock()
	if got1 != "ep-title,ep-overview" {
		t.Fatalf("expected refreshed IDs ep-title,ep-overview, got %q", got1)
	}

	// forceS01E01=true always refreshes S01E01 even if title & overview look normal
	cntForce, err := client.RefreshStaleActivationPlaceholders(ctx, "ser-1", true)
	if err != nil || cntForce != 3 {
		t.Fatalf("expected forceS01E01=true to refresh all 3 flagged items, got cnt=%d err=%v", cntForce, err)
	}

	// Bumper runtime triggers refresh even with forceS01E01=false
	mu.Lock()
	refreshedIDs = nil
	mu.Unlock()
	cntBumper, err := client.RefreshStaleActivationPlaceholders(ctx, "ser-bumper", false)
	if err != nil || cntBumper != 1 {
		t.Fatalf("expected bumper S01E01 to refresh, got cnt=%d err=%v", cntBumper, err)
	}
}

func TestEnsureShardLocationsAndHasItemAtShardPath(t *testing.T) {
	var mu sync.Mutex
	movieLocs := []string{"/media/strm/Movies"}
	tvLocs := []string{"/media/strm/TV Shows"}
	var addedRequests []map[string]any
	var notifiedPaths []string

	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			mu.Lock()
			mLocs := append([]string(nil), movieLocs...)
			tLocs := append([]string(nil), tvLocs...)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name": "Movies", "CollectionType": "movies", "ItemId": "45715", "Guid": "m-guid",
					"Locations": mLocs, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				},
				{
					"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525", "Guid": "t-guid",
					"Locations": tLocs, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				},
			})
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		case r.URL.Path == "/Library/VirtualFolders/Paths" && r.Method == http.MethodPost:
			var body map[string]any
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			id, _ := body["Id"].(string)
			path, _ := body["Path"].(string)
			mu.Lock()
			addedRequests = append(addedRequests, body)
			if id == "45715" {
				movieLocs = append(movieLocs, path)
			} else if id == "70525" {
				tvLocs = append(tvLocs, path)
			}
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Library/VirtualFolders/Paths/Delete" && r.Method == http.MethodPost:
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Library/Media/Updated" && r.Method == http.MethodPost:
			var payload struct {
				Updates []struct {
					Path string `json:"Path"`
				} `json:"Updates"`
			}
			_ = json.NewDecoder(r.Body).Decode(&payload)
			mu.Lock()
			for _, u := range payload.Updates {
				notifiedPaths = append(notifiedPaths, u.Path)
			}
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.550":
			// Merged movie whose primary Path is still legacy, with new MediaSource in Movie Shards/02
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{
						"Id":   "mv-550",
						"Name": "Fight Club",
						"Path": "/media/strm/Movies/Fight Club (1999) [tmdbid=550]/Fight Club (1999).strm",
						"MediaSources": []map[string]any{
							{"Path": "/media/strm/Movies/Fight Club (1999) [tmdbid=550]/Fight Club (1999).strm"},
							{"Path": "/media/strm/Movie Shards/02/Fight Club (1999) [tmdbid=550]/Fight Club (1999).strm"},
						},
					},
				},
			})
		case r.URL.Path == "/Items" && r.URL.Query().Get("AnyProviderIdEquals") == "tmdb.1396":
			// Auto-grouped series whose top-level Path is still TV Shows, with episodes in TV Shards/01
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{
						"Id":   "srs-1396",
						"Name": "Breaking Bad",
						"Path": "/media/strm/TV Shows/Breaking Bad (2008) [tmdbid=1396]",
					},
				},
			})
		case r.URL.Path == "/Shows/srs-1396/Episodes":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"Items": []map[string]any{
					{
						"Id":                "ep-1",
						"ParentIndexNumber": 1,
						"IndexNumber":       1,
						"Path":              "/media/strm/TV Shows/Breaking Bad (2008) [tmdbid=1396]/Season 01/Breaking Bad - S01E01.strm",
						"MediaSources": []map[string]any{
							{"Path": "/media/strm/TV Shards/01/Breaking Bad (2008) [tmdbid=1396]/Season 01/Breaking Bad - S01E01.strm"},
						},
					},
				},
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 1, "Items": []any{}})
		}
	}))
	defer mockServer.Close()

	client := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k"})
	ctx := context.Background()
	if err := client.DiscoverLibraries(ctx); err != nil {
		t.Fatalf("DiscoverLibraries failed: %v", err)
	}

	shards := []string{"00", "01", "02"}
	addedM, err := client.EnsureShardLocations(ctx, "movie", shards)
	if err != nil || addedM != 3 {
		t.Fatalf("EnsureShardLocations movie = added %d err=%v; want 3", addedM, err)
	}
	// Idempotent re-run adds 0 more
	addedM2, err := client.EnsureShardLocations(ctx, "movie", shards)
	if err != nil || addedM2 != 0 {
		t.Fatalf("EnsureShardLocations idempotent = added %d err=%v; want 0", addedM2, err)
	}
	addedTV, err := client.EnsureShardLocations(ctx, "series", shards)
	if err != nil || addedTV != 3 {
		t.Fatalf("EnsureShardLocations series = added %d err=%v; want 3", addedTV, err)
	}

	mu.Lock()
	if len(addedRequests) != 6 {
		t.Fatalf("expected 6 AddMediaPath POSTs total, got %d", len(addedRequests))
	}
	for _, req := range addedRequests {
		if req["RefreshLibrary"] != false {
			t.Fatalf("expected RefreshLibrary=false in AddMediaPath payload, got %+v", req)
		}
	}
	mu.Unlock()

	if snap := client.StatusSnapshot(); snap["movies_locations_count"] != 4 || snap["tv_locations_count"] != 4 ||
		snap["movies_shards_ready"] != true || snap["tv_shards_ready"] != true {
		t.Fatalf("unexpected StatusSnapshot shard fields: %+v", snap)
	}

	// Verify MediaSources / Episode shard detection
	if !client.HasItemAtShardPath(ctx, "movie", "02", "550", "", "Fight Club", "Fight Club (1999) [tmdbid=550]") {
		t.Fatalf("expected HasItemAtShardPath movie in shard 02 via MediaSources")
	}
	if client.HasItemAtShardPath(ctx, "movie", "01", "550", "", "Fight Club", "Fight Club (1999) [tmdbid=550]") {
		t.Fatalf("did not expect movie 550 in shard 01")
	}
	if !client.HasItemAtShardPath(ctx, "series", "01", "1396", "", "Breaking Bad", "Breaking Bad (2008) [tmdbid=1396]") {
		t.Fatalf("expected HasItemAtShardPath series in shard 01 via Episode MediaSources")
	}
	if client.HasItemAtShardPath(ctx, "series", "02", "1396", "", "Breaking Bad", "Breaking Bad (2008) [tmdbid=1396]") {
		t.Fatalf("did not expect series 1396 in shard 02")
	}

	// Verify shard-scoped NotifyMediaUpdatedInShard
	if err := client.NotifyMediaUpdatedInShard(ctx, "series", "01", "Breaking Bad (2008) [tmdbid=1396]", "Created"); err != nil {
		t.Fatalf("NotifyMediaUpdatedInShard failed: %v", err)
	}
	mu.Lock()
	if len(notifiedPaths) != 1 || notifiedPaths[0] != "/media/strm/TV Shards/01/Breaking Bad (2008) [tmdbid=1396]" {
		t.Fatalf("unexpected shard notification paths: %v", notifiedPaths)
	}
	mu.Unlock()
}

func TestEnsureShardLocationsNASBackoffAndMultiLibraryProbe(t *testing.T) {
	ctx := context.Background()
	shards := []string{"00", "01", "02", "03"}
	probeFile := "fencerr_shard_probe_test.tmp"

	// Scenario 1: NAS cache lag backoff via /Environment/DirectoryContents (2 misses, visible on 3rd attempt)
	t.Run("NASCacheLagProbeBackoff", func(t *testing.T) {
		var mu sync.Mutex
		var probeAttempts atomic.Int32
		movieLocs := []string{"/nas/strm/Movies"}
		mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.URL.Path == "/Library/VirtualFolders":
				mu.Lock()
				ml := append([]string(nil), movieLocs...)
				mu.Unlock()
				_ = json.NewEncoder(w).Encode([]map[string]any{{
					"Name": "Movies", "CollectionType": "movies", "ItemId": "lib-m", "Guid": "g-m",
					"Locations": ml, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				}})
			case r.URL.Path == "/System/Configuration":
				_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
			case r.URL.Path == "/Environment/DirectoryContents":
				p := r.URL.Query().Get("Path")
				switch p {
				case "/nas/strm":
					att := probeAttempts.Add(1)
					if att < 3 {
						// NAS cache still stale: only old Movies directory visible
						_ = json.NewEncoder(w).Encode([]DirectoryEntry{
							{Name: "Movies", Path: "/nas/strm/Movies", Type: "Directory"},
						})
						return
					}
					_ = json.NewEncoder(w).Encode([]DirectoryEntry{
						{Name: "Movies", Path: "/nas/strm/Movies", Type: "Directory"},
						{Name: "Movie Shards", Path: "/nas/strm/Movie Shards", Type: "Directory"},
						{Name: probeFile, Path: "/nas/strm/" + probeFile, Type: "File"},
					})
				case "/nas/strm/Movie Shards":
					_ = json.NewEncoder(w).Encode([]DirectoryEntry{
						{Name: "00", Path: "/nas/strm/Movie Shards/00", Type: "Directory"},
						{Name: "01", Path: "/nas/strm/Movie Shards/01", Type: "Directory"},
						{Name: "02", Path: "/nas/strm/Movie Shards/02", Type: "Directory"},
						{Name: "03", Path: "/nas/strm/Movie Shards/03", Type: "Directory"},
					})
				default:
					http.Error(w, "not found", http.StatusNotFound)
				}
			case r.URL.Path == "/Library/VirtualFolders/Paths" && r.Method == http.MethodPost:
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				p, _ := body["Path"].(string)
				mu.Lock()
				movieLocs = append(movieLocs, p)
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 0, "Items": []any{}})
			}
		}))
		defer mockServer.Close()

		client := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k"})
		client.SetTestShardRetryDelays([]time.Duration{5 * time.Millisecond, 5 * time.Millisecond, 5 * time.Millisecond})
		if err := client.DiscoverLibraries(ctx); err != nil {
			t.Fatalf("DiscoverLibraries failed: %v", err)
		}
		added, err := client.EnsureShardLocationsWithProbe(ctx, "movie", shards, probeFile)
		if err != nil || added != 4 {
			t.Fatalf("EnsureShardLocationsWithProbe = added %d err=%v; want 4", added, err)
		}
		if probeAttempts.Load() != 3 {
			t.Fatalf("expected 3 DirectoryContents attempts before NAS visibility settled, got %d", probeAttempts.Load())
		}
	})

	// Scenario 2: Multi-library + multi-location auto-selection without EMBY_MOVIES_LIBRARY or EMBY_MEDIA_PATH
	t.Run("MultiLibraryAndLocationAutoSelection", func(t *testing.T) {
		var mu sync.Mutex
		localLocs := []string{"/share/Plex/Movies"}
		fencerrLocs := []string{"/share/Other/Movies", "/share/strm/Movies"}
		var addedIDs []string
		var addedPaths []string

		mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.URL.Path == "/Library/VirtualFolders":
				mu.Lock()
				l1 := append([]string(nil), localLocs...)
				l2 := append([]string(nil), fencerrLocs...)
				mu.Unlock()
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{
						"Name": "Local Movies", "CollectionType": "movies", "ItemId": "lib-local", "Guid": "g-local",
						"Locations": l1, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
					},
					{
						"Name": "Fencerr Movies", "CollectionType": "movies", "ItemId": "lib-fencerr", "Guid": "g-fencerr",
						"Locations": l2, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
					},
				})
			case r.URL.Path == "/System/Configuration":
				_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
			case r.URL.Path == "/Environment/DirectoryContents":
				switch r.URL.Query().Get("Path") {
				case "/share/Plex":
					_ = json.NewEncoder(w).Encode([]DirectoryEntry{
						{Name: "Movies", Path: "/share/Plex/Movies", Type: "Directory"},
					})
				case "/share/Other":
					_ = json.NewEncoder(w).Encode([]DirectoryEntry{
						{Name: "Movies", Path: "/share/Other/Movies", Type: "Directory"},
					})
				case "/share/strm":
					_ = json.NewEncoder(w).Encode([]DirectoryEntry{
						{Name: "Movies", Path: "/share/strm/Movies", Type: "Directory"},
						{Name: "Movie Shards", Path: "/share/strm/Movie Shards", Type: "Directory"},
						{Name: probeFile, Path: "/share/strm/" + probeFile, Type: "File"},
					})
				case "/share/strm/Movie Shards":
					_ = json.NewEncoder(w).Encode([]DirectoryEntry{
						{Name: "00", Path: "/share/strm/Movie Shards/00", Type: "Directory"},
						{Name: "01", Path: "/share/strm/Movie Shards/01", Type: "Directory"},
						{Name: "02", Path: "/share/strm/Movie Shards/02", Type: "Directory"},
						{Name: "03", Path: "/share/strm/Movie Shards/03", Type: "Directory"},
					})
				default:
					http.Error(w, "not found", http.StatusNotFound)
				}
			case r.URL.Path == "/Library/VirtualFolders/Paths" && r.Method == http.MethodPost:
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				id, _ := body["Id"].(string)
				p, _ := body["Path"].(string)
				mu.Lock()
				addedIDs = append(addedIDs, id)
				addedPaths = append(addedPaths, p)
				if id == "lib-local" {
					localLocs = append(localLocs, p)
				} else if id == "lib-fencerr" {
					fencerrLocs = append(fencerrLocs, p)
				}
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 0, "Items": []any{}})
			}
		}))
		defer mockServer.Close()

		client := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k"})
		client.SetTestShardRetryDelays([]time.Duration{5 * time.Millisecond})
		if err := client.DiscoverLibraries(ctx); err != nil {
			t.Fatalf("DiscoverLibraries failed: %v", err)
		}
		added, err := client.EnsureShardLocationsWithProbe(ctx, "movie", shards, probeFile)
		if err != nil || added != 4 {
			t.Fatalf("EnsureShardLocationsWithProbe = added %d err=%v; want 4", added, err)
		}
		if client.GetLibraryID("movie") != "lib-fencerr" {
			t.Fatalf("expected active movie library switched to lib-fencerr, got %q", client.GetLibraryID("movie"))
		}
		if gotRoot := client.GetItemEmbyRootPath("movie", "02"); gotRoot != "/share/strm/Movie Shards/02" {
			t.Fatalf("expected Emby root path /share/strm/Movie Shards/02, got %q", gotRoot)
		}
		mu.Lock()
		for i, id := range addedIDs {
			if id != "lib-fencerr" || !strings.HasPrefix(addedPaths[i], "/share/strm/Movie Shards/") {
				t.Fatalf("unexpected AddLibraryPath target id=%q path=%q", id, addedPaths[i])
			}
		}
		if len(localLocs) != 1 {
			t.Fatalf("did not expect Local Movies touched, locations=%v", localLocs)
		}
		mu.Unlock()
	})

	// Scenario 3: AddLibraryPath 404 retry fallback when DirectoryContents returns 403 Forbidden
	t.Run("AddLibraryPath404RetryFallbackWhenProbeUnsupported", func(t *testing.T) {
		var mu sync.Mutex
		var addCallsFor00 atomic.Int32
		movieLocs := []string{"/media/strm/Movies"}

		mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.URL.Path == "/Library/VirtualFolders":
				mu.Lock()
				ml := append([]string(nil), movieLocs...)
				mu.Unlock()
				_ = json.NewEncoder(w).Encode([]map[string]any{{
					"Name": "Movies", "CollectionType": "movies", "ItemId": "lib-m", "Guid": "g-m",
					"Locations": ml, "LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				}})
			case r.URL.Path == "/System/Configuration":
				_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
			case r.URL.Path == "/Environment/DirectoryContents":
				http.Error(w, "Forbidden", http.StatusForbidden)
			case r.URL.Path == "/Library/VirtualFolders/Paths" && r.Method == http.MethodPost:
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				p, _ := body["Path"].(string)
				if strings.HasSuffix(p, "/00") && addCallsFor00.Add(1) < 3 {
					http.Error(w, "The file '"+p+"' could not be found.", http.StatusNotFound)
					return
				}
				mu.Lock()
				movieLocs = append(movieLocs, p)
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 0, "Items": []any{}})
			}
		}))
		defer mockServer.Close()

		client := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k"})
		client.SetTestShardRetryDelays([]time.Duration{5 * time.Millisecond, 5 * time.Millisecond, 5 * time.Millisecond})
		if err := client.DiscoverLibraries(ctx); err != nil {
			t.Fatalf("DiscoverLibraries failed: %v", err)
		}
		added, err := client.EnsureShardLocationsWithProbe(ctx, "movie", shards, probeFile)
		if err != nil || added != 4 {
			t.Fatalf("EnsureShardLocationsWithProbe fallback retry = added %d err=%v; want 4", added, err)
		}
		if addCallsFor00.Load() != 3 {
			t.Fatalf("expected 3 AddLibraryPath attempts on shard 00 before succeeding, got %d", addCallsFor00.Load())
		}
	})
}

func TestShardFolderIDCacheTriggerAndCrossLibraryRTMPause(t *testing.T) {
	ctx := context.Background()

	t.Run("FolderIDCacheAndLazyPathLookup", func(t *testing.T) {
		var m00Refreshes, m01Refreshes, t02Refreshes, libRootRefreshes, pathLookupCalls atomic.Int32

		mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.URL.Path == "/Library/VirtualFolders":
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{
						"Name": "Movies", "CollectionType": "movies", "ItemId": "45715",
						"Locations":      []string{"/media/strm/Movies", "/media/strm/Movie Shards/00", "/media/strm/Movie Shards/01"},
						"LibraryOptions": map[string]any{"EnableRealtimeMonitor": false},
					},
					{
						"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525",
						"Locations":      []string{"/media/strm/TV Shows", "/media/strm/TV Shards/02"},
						"LibraryOptions": map[string]any{"EnableRealtimeMonitor": false},
					},
				})
			case r.URL.Path == "/System/Configuration":
				_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
			case r.URL.Path == "/Items" && r.URL.Query().Get("ParentId") == "1":
				// Intentionally omit Movie Shards/01 to exercise lazy GET /Items?Path=... lookup
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{
						{"Id": "fld-m-leg", "Path": "/media/strm/Movies", "Type": "Folder"},
						{"Id": "fld-m00", "Path": "/media/strm/Movie Shards/00", "Type": "Folder"},
						{"Id": "fld-t-leg", "Path": "/media/strm/TV Shows", "Type": "Folder"},
						{"Id": "fld-t02", "Path": "/media/strm/TV Shards/02", "Type": "Folder"},
						{"Id": "fld-other", "Path": "/other/folder", "Type": "Folder"},
					},
				})
			case r.URL.Path == "/Items" && r.URL.Query().Get("Path") == "/media/strm/Movie Shards/01":
				pathLookupCalls.Add(1)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{
						{"Id": "fld-m01", "Path": "/media/strm/Movie Shards/01", "Type": "Folder"},
					},
				})
			case r.URL.Path == "/Items/fld-m00/Refresh":
				m00Refreshes.Add(1)
				w.WriteHeader(http.StatusNoContent)
			case r.URL.Path == "/Items/fld-m01/Refresh":
				m01Refreshes.Add(1)
				w.WriteHeader(http.StatusNoContent)
			case r.URL.Path == "/Items/fld-t02/Refresh":
				t02Refreshes.Add(1)
				w.WriteHeader(http.StatusNoContent)
			case r.URL.Path == "/Items/45715/Refresh" || r.URL.Path == "/Items/70525/Refresh":
				libRootRefreshes.Add(1)
				w.WriteHeader(http.StatusNoContent)
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 0, "Items": []any{}})
			}
		}))
		defer mockServer.Close()

		client := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k"})
		if err := client.DiscoverLibraries(ctx); err != nil {
			t.Fatalf("DiscoverLibraries failed: %v", err)
		}

		if id := client.GetShardFolderID(ctx, "movie", "00"); id != "fld-m00" {
			t.Fatalf("GetShardFolderID(movie, 00) = %q; want fld-m00", id)
		}
		if err := client.TriggerShardRefresh(ctx, "movie", "00"); err != nil {
			t.Fatal(err)
		}
		if err := client.TriggerShardRefresh(ctx, "series", "02"); err != nil {
			t.Fatal(err)
		}
		if err := client.TriggerShardRefresh(ctx, "movie", "01"); err != nil {
			t.Fatal(err)
		}
		if err := client.TriggerShardRefresh(ctx, "movie", "01"); err != nil {
			t.Fatal(err)
		}
		if pathLookupCalls.Load() != 1 {
			t.Fatalf("expected lazy /Items?Path= called once then cached, got %d", pathLookupCalls.Load())
		}
		if m00Refreshes.Load() != 1 || m01Refreshes.Load() != 2 || t02Refreshes.Load() != 1 || libRootRefreshes.Load() != 0 {
			t.Fatalf("expected shard-only refreshes (m00=%d m01=%d t02=%d libRoots=%d)",
				m00Refreshes.Load(), m01Refreshes.Load(), t02Refreshes.Load(), libRootRefreshes.Load())
		}
	})

	t.Run("CrossLibraryPauseAndShardTargetedFallback", func(t *testing.T) {
		var rtmEnabled atomic.Bool
		var moviesActive atomic.Bool
		var tvSampleReady atomic.Bool
		var shard02RefreshCalls, tvRootRefreshCalls atomic.Int32

		mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.URL.Path == "/Library/VirtualFolders":
				var mProg any
				if moviesActive.Load() {
					mProg = 55.0
				}
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{
						"Name": "Movies", "CollectionType": "movies", "ItemId": "45715",
						"Locations":       []string{"/media/strm/Movies"},
						"LibraryOptions":  map[string]any{"EnableRealtimeMonitor": rtmEnabled.Load()},
						"RefreshProgress": mProg,
					},
					{
						"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525",
						"Locations":      []string{"/media/strm/TV Shows", "/media/strm/TV Shards/02"},
						"LibraryOptions": map[string]any{"EnableRealtimeMonitor": rtmEnabled.Load()},
					},
				})
			case r.URL.Path == "/System/Configuration":
				_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
			case r.URL.Path == "/ScheduledTasks":
				_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
			case r.URL.Path == "/Items" && r.URL.Query().Get("ParentId") == "1":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{
						{"Id": "fld-t02", "Path": "/media/strm/TV Shards/02", "Type": "Folder"},
					},
				})
			case r.URL.Path == "/Items/fld-t02/Refresh":
				shard02RefreshCalls.Add(1)
				tvSampleReady.Store(true)
				w.WriteHeader(http.StatusNoContent)
			case r.URL.Path == "/Items/70525/Refresh":
				tvRootRefreshCalls.Add(1)
				w.WriteHeader(http.StatusNoContent)
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 10, "Items": []any{}})
			}
		}))
		defer mockServer.Close()

		// 1. Movies scanning pauses TV RTM pickup deadline (> 35ms) until Movies finishes, preventing premature fallback
		rtmEnabled.Store(true)
		moviesActive.Store(true)
		tvSampleReady.Store(false)
		client := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k"})
		client.SetTestTimings(10*time.Millisecond, 35*time.Millisecond, 500*time.Millisecond)
		client.SetTestMonitorDelay(0)
		_ = client.DiscoverLibraries(ctx)

		go func() {
			time.Sleep(70 * time.Millisecond)
			moviesActive.Store(false)
			time.Sleep(10 * time.Millisecond)
			tvSampleReady.Store(true)
		}()

		sampleFn := func(context.Context) bool { return tvSampleReady.Load() }
		res1 := client.WaitForLibraryBatchSyncForShard(ctx, "series", "02", 10, 0, sampleFn, nil)
		if !res1.UsedRealtime || res1.FallbackScan || !res1.Verified || shard02RefreshCalls.Load() != 0 {
			t.Fatalf("expected cross-library pause to avoid premature fallback, got res=%+v shardCalls=%d", res1, shard02RefreshCalls.Load())
		}

		// 2. Silent RTM with Movies idle falls back strictly to shard Folder fld-t02 (never library 70525)
		tvSampleReady.Store(false)
		res2 := client.WaitForLibraryBatchSyncForShard(ctx, "series", "02", 10, 0, sampleFn, nil)
		if !res2.FallbackScan || !res2.Verified || shard02RefreshCalls.Load() != 1 || tvRootRefreshCalls.Load() != 0 {
			t.Fatalf("expected RTM fallback to hit fld-t02 only, got res=%+v shardCalls=%d rootCalls=%d",
				res2, shard02RefreshCalls.Load(), tvRootRefreshCalls.Load())
		}

		// 3. RTM OFF targets fld-t02 directly
		rtmEnabled.Store(false)
		tvSampleReady.Store(false)
		_ = client.DiscoverLibraries(ctx)
		res3 := client.WaitForLibraryBatchSyncForShard(ctx, "series", "02", 10, 0, sampleFn, nil)
		if res3.UsedRealtime || !res3.Verified || shard02RefreshCalls.Load() != 2 || tvRootRefreshCalls.Load() != 0 {
			t.Fatalf("expected RTM-OFF direct call to hit fld-t02 only, got res=%+v shardCalls=%d rootCalls=%d",
				res3, shard02RefreshCalls.Load(), tvRootRefreshCalls.Load())
		}
	})
}

func TestWaitForRTMSettleBehavior(t *testing.T) {
	ctx := context.Background()
	var rtmEnabled atomic.Bool
	var tvActive atomic.Bool
	var refreshCalls atomic.Int32

	mockServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/Library/VirtualFolders":
			var prog any
			if tvActive.Load() {
				prog = 45.0
			}
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"Name": "TV shows", "CollectionType": "tvshows", "ItemId": "70525",
				"Locations":       []string{"/media/strm/TV Shows"},
				"LibraryOptions":  map[string]any{"EnableRealtimeMonitor": rtmEnabled.Load()},
				"RefreshProgress": prog,
			}})
		case r.URL.Path == "/System/Configuration":
			_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
		case strings.Contains(r.URL.Path, "Refresh"):
			refreshCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": 0, "Items": []any{}})
		}
	}))
	defer mockServer.Close()

	// (a) RTM OFF -> returns immediately without waiting or refreshing
	rtmEnabled.Store(false)
	tvActive.Store(true)
	c := NewClient(&models.Config{EmbyURL: mockServer.URL, EmbyAPIKey: "k"})
	c.SetTestTimings(10*time.Millisecond, 20*time.Millisecond, 200*time.Millisecond)
	c.SetTestMonitorDelay(15 * time.Millisecond)
	_ = c.DiscoverLibraries(ctx)
	start := time.Now()
	if vip := c.WaitForRTMSettle(ctx, "series", nil); vip || time.Since(start) > 25*time.Millisecond {
		t.Fatalf("expected immediate return when RTM OFF, vip=%v dur=%v", vip, time.Since(start))
	}

	// (b) RTM ON & Emby becomes active -> waits for idle with 0 Refresh API calls
	rtmEnabled.Store(true)
	tvActive.Store(false)
	_ = c.DiscoverLibraries(ctx)
	go func() {
		time.Sleep(10 * time.Millisecond)
		tvActive.Store(true)
		time.Sleep(50 * time.Millisecond)
		tvActive.Store(false)
	}()
	start = time.Now()
	if vip := c.WaitForRTMSettle(ctx, "series", nil); vip {
		t.Fatalf("did not expect VIP interruption")
	}
	if elapsed := time.Since(start); elapsed < 50*time.Millisecond {
		t.Fatalf("expected WaitForRTMSettle to wait for active walk to clear (>=50ms), got %v", elapsed)
	}
	if refreshCalls.Load() != 0 {
		t.Fatalf("WaitForRTMSettle must never trigger Refresh calls, got %d", refreshCalls.Load())
	}

	// (c) Yields immediately when VIP becomes active
	tvActive.Store(true)
	var vipFlag atomic.Bool
	go func() {
		time.Sleep(15 * time.Millisecond)
		vipFlag.Store(true)
	}()
	start = time.Now()
	if vip := c.WaitForRTMSettle(ctx, "series", vipFlag.Load); !vip || time.Since(start) > 100*time.Millisecond {
		t.Fatalf("expected immediate VIP yield, got vip=%v dur=%v", vip, time.Since(start))
	}
	if refreshCalls.Load() != 0 {
		t.Fatalf("expected 0 Refresh calls across all WaitForRTMSettle modes, got %d", refreshCalls.Load())
	}
}

func TestWaitForLibraryBatchSyncForShardDeleteOnlyEarlyExit(t *testing.T) {
	ctx := context.Background()

	newMock := func(moviesCount *atomic.Int32, shardRefreshCalls *atomic.Int32) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.URL.Path == "/Library/VirtualFolders":
				_ = json.NewEncoder(w).Encode([]map[string]any{{
					"Name": "Movies", "CollectionType": "movies", "ItemId": "45715",
					"Locations":      []string{"/media/strm/Movies", "/media/strm/Movie Shards/19"},
					"LibraryOptions": map[string]any{"EnableRealtimeMonitor": true},
				}})
			case r.URL.Path == "/System/Configuration":
				_, _ = w.Write([]byte(`{"LibraryMonitorDelaySeconds": 10}`))
			case r.URL.Path == "/ScheduledTasks":
				_ = json.NewEncoder(w).Encode([]map[string]any{{"Key": "RefreshLibrary", "State": "Idle"}})
			case r.URL.Path == "/Items" && r.URL.Query().Get("ParentId") == "1":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"Items": []map[string]any{
						{"Id": "fld-m19", "Path": "/media/strm/Movie Shards/19", "Type": "Folder"},
					},
				})
			case r.URL.Path == "/Items/fld-m19/Refresh":
				shardRefreshCalls.Add(1)
				w.WriteHeader(http.StatusNoContent)
			case strings.HasSuffix(r.URL.Path, "/Refresh"):
				shardRefreshCalls.Add(1)
				w.WriteHeader(http.StatusNoContent)
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"TotalRecordCount": moviesCount.Load(), "Items": []any{}})
			}
		}))
	}

	t.Run("FastRTMDeleteExitsEarlyWithoutFallback", func(t *testing.T) {
		var moviesCount, shardRefreshCalls atomic.Int32
		moviesCount.Store(100)
		srv := newMock(&moviesCount, &shardRefreshCalls)
		defer srv.Close()

		c := NewClient(&models.Config{EmbyURL: srv.URL, EmbyAPIKey: "k"})
		c.SetTestTimings(5*time.Millisecond, 120*time.Millisecond, 500*time.Millisecond)
		c.SetTestMonitorDelay(15 * time.Millisecond)
		if err := c.DiscoverLibraries(ctx); err != nil {
			t.Fatal(err)
		}

		go func() {
			time.Sleep(20 * time.Millisecond)
			moviesCount.Store(99)
		}()

		res := c.WaitForLibraryBatchSyncForShard(ctx, "movie", "19", 100, -1, nil, nil)
		if !res.UsedRealtime || res.FallbackScan || !res.Verified || !res.HasAfterCount || res.AfterCount != 99 {
			t.Fatalf("expected fast RTM delete early exit, got %+v", res)
		}
		if shardRefreshCalls.Load() != 0 {
			t.Fatalf("expected 0 /Refresh calls on RTM delete early exit, got %d", shardRefreshCalls.Load())
		}
		if res.Duration >= 120*time.Millisecond {
			t.Fatalf("expected early exit before pickupDeadline (120ms), got %v", res.Duration)
		}
	})

	t.Run("MixedNetNegativeBatchWaitsForSampleCheck", func(t *testing.T) {
		var moviesCount, shardRefreshCalls atomic.Int32
		var sampleReady atomic.Bool
		var exitedEarlyWithoutSample atomic.Bool
		moviesCount.Store(98) // already dropped by 2 (1 add + 3 deletes = -2 net)
		srv := newMock(&moviesCount, &shardRefreshCalls)
		defer srv.Close()

		c := NewClient(&models.Config{EmbyURL: srv.URL, EmbyAPIKey: "k"})
		c.SetTestTimings(5*time.Millisecond, 150*time.Millisecond, 500*time.Millisecond)
		c.SetTestMonitorDelay(20 * time.Millisecond)
		if err := c.DiscoverLibraries(ctx); err != nil {
			t.Fatal(err)
		}

		go func() {
			time.Sleep(45 * time.Millisecond)
			sampleReady.Store(true)
		}()

		start := time.Now()
		res := c.WaitForLibraryBatchSyncForShard(ctx, "movie", "19", 100, -2, func(context.Context) bool {
			if time.Since(start) < 20*time.Millisecond {
				exitedEarlyWithoutSample.Store(true)
			}
			return sampleReady.Load()
		}, nil)
		if exitedEarlyWithoutSample.Load() {
			t.Fatalf("sampleCheckFn must not run before monitorDelay")
		}
		if !res.UsedRealtime || res.FallbackScan || !res.Verified || !res.HasAfterCount || res.AfterCount != 98 {
			t.Fatalf("expected mixed net-negative batch to succeed after sample ready, got %+v", res)
		}
		if shardRefreshCalls.Load() != 0 {
			t.Fatalf("expected 0 /Refresh calls, got %d", shardRefreshCalls.Load())
		}
		if res.Duration < 40*time.Millisecond {
			t.Fatalf("expected batch to wait until sampleReady (~45ms), got %v", res.Duration)
		}
	})

	t.Run("UnindexedDeleteFallsBackToShardRefresh", func(t *testing.T) {
		var moviesCount, shardRefreshCalls atomic.Int32
		moviesCount.Store(100)
		srv := newMock(&moviesCount, &shardRefreshCalls)
		defer srv.Close()

		c := NewClient(&models.Config{EmbyURL: srv.URL, EmbyAPIKey: "k"})
		c.SetTestTimings(5*time.Millisecond, 35*time.Millisecond, 500*time.Millisecond)
		c.SetTestMonitorDelay(10 * time.Millisecond)
		if err := c.DiscoverLibraries(ctx); err != nil {
			t.Fatal(err)
		}

		res := c.WaitForLibraryBatchSyncForShard(ctx, "movie", "19", 100, -1, nil, nil)
		if !res.FallbackScan || res.Verified || shardRefreshCalls.Load() != 1 {
			t.Fatalf("expected clean fallback to shard refresh with Verified=false, got res=%+v calls=%d", res, shardRefreshCalls.Load())
		}
	})
}

func TestWaitForRTMSettleFetchesVirtualFoldersOncePerTick(t *testing.T) {
	var vfCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/Library/VirtualFolders" {
			n := vfCalls.Add(1)
			// Return active refresh on first poll tick (call 1), then idle on call 2.
			var pct *float64
			if n == 1 {
				v := 42.0
				pct = &v
			}
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"Name":            "Movies",
					"CollectionType":  "movies",
					"ItemId":          "100",
					"Locations":       []string{"/media/Movies"},
					"RefreshProgress": pct,
					"LibraryOptions":  map[string]any{"EnableRealtimeMonitor": true},
				},
			})
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Items":[]}`))
	}))
	defer srv.Close()

	c := NewClient(&models.Config{EmbyURL: srv.URL, EmbyAPIKey: "k"})
	c.SetTimingConfig(TimingConfig{
		PollInterval:        10 * time.Millisecond,
		RTMSettleObservePad: 40 * time.Millisecond,
		RTMSettleMaxObserve: 100 * time.Millisecond,
	})
	c.SetTestMonitorDelay(0)

	ctx := context.Background()
	if err := c.DiscoverLibraries(ctx); err != nil {
		t.Fatal(err)
	}
	vfCalls.Store(0)

	if interrupted := c.WaitForRTMSettle(ctx, "movie", nil); interrupted {
		t.Fatalf("expected WaitForRTMSettle not to be interrupted")
	}
	// Tick 1 observes active (1 call), tick 2 observes idle (1 call) -> exactly 2 calls total (not 4).
	if got := vfCalls.Load(); got != 2 {
		t.Fatalf("expected exactly 2 VirtualFolders fetches (1 per poll tick), got %d", got)
	}
}
