package models

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func TestShardValidationAndNames(t *testing.T) {
	for _, valid := range []int{2, 4, 8, 16, 32, 64, 128, 256} {
		if !IsValidShardCount(valid) {
			t.Errorf("IsValidShardCount(%d) = false; want true", valid)
		}
	}
	for _, invalid := range []int{-1, 0, 1, 3, 6, 15, 24, 50, 512} {
		if IsValidShardCount(invalid) {
			t.Errorf("IsValidShardCount(%d) = true; want false", invalid)
		}
	}

	names := ShardNames(16)
	if len(names) != 16 || names[0] != "00" || names[15] != "15" {
		t.Fatalf("unexpected ShardNames(16): %v", names)
	}
	if ShardNames(0) != nil {
		t.Fatalf("ShardNames(0) should be nil")
	}
}

func TestComputeShardDeterminismAndPowerOf2Expansion(t *testing.T) {
	if got := ComputeShard("movie", 1, "550", "", "Fight Club", 1999, 0); got != "" {
		t.Fatalf("expected empty shard when shardCount=0, got %q", got)
	}

	a := ComputeShard("movie", 101, "550", "tt0137523", "Fight Club", 1999, 16)
	b := ComputeShard("movie", 999, "550", "", "Different Title", 2020, 16)
	if a == "" || a != b {
		t.Fatalf("expected identical shard for same TMDB ID across different IDs/titles: %q vs %q", a, b)
	}

	// Power-of-2 expansion invariant: expanding 16 -> 32 keeps every item either in shard k or k+16.
	kept := 0
	total := 200
	for i := 1; i <= total; i++ {
		s16 := ComputeShard("series", i, fmt.Sprintf("%d", 10000+i), "", "Show", 2024, 16)
		s32 := ComputeShard("series", i, fmt.Sprintf("%d", 10000+i), "", "Show", 2024, 32)
		if s16 == s32 {
			kept++
		}
	}
	if kept == 0 || kept == total {
		t.Fatalf("expected partial (~50%%) stability on 16->32 expansion, kept %d/%d", kept, total)
	}
}

func TestShardPathsAndInotifyRecommendations(t *testing.T) {
	if got := ItemRootDir("/data/strm", "movie", ""); got != filepath.Join("/data/strm", "Movies") {
		t.Errorf("legacy movie root = %q", got)
	}
	if got := ItemRootDir("/data/strm", "series", "07"); got != filepath.Join("/data/strm", "TV Shards", "07") {
		t.Errorf("sharded tv root = %q", got)
	}
	if got := ItemRelFolderPath("movie", "03", "Fight Club (1999)"); got != filepath.Join("Movie Shards", "03", "Fight Club (1999)") {
		t.Errorf("sharded movie rel = %q", got)
	}
	if got := ItemRelFolderPath("series", "", "Show (2024)"); got != filepath.Join("TV Shows", "Show (2024)") {
		t.Errorf("legacy tv rel = %q", got)
	}

	if got := RecommendShardCountForInotify(128, true); got != 16 {
		t.Errorf("128 instances -> %d; want 16", got)
	}
	if got := RecommendShardCountForInotify(0, false); got != 16 {
		t.Errorf("unreadable instances -> %d; want 16", got)
	}
	if got := RecommendShardCountForInotify(256, true); got != 32 {
		t.Errorf("256 instances -> %d; want 32", got)
	}
	if got := RecommendShardCountForInotify(512, true); got != 64 {
		t.Errorf("512 instances -> %d; want 64", got)
	}
	if got := EstimatedInotifyInstancesPerEmby(16); got != 42 {
		t.Errorf("EstimatedInotifyInstancesPerEmby(16) = %d; want 42", got)
	}
}

func TestTimeWindowAndPostWindowGrace(t *testing.T) {
	w, enabled, err := ParseTimeWindow("02:00-05:00")
	if err != nil || !enabled {
		t.Fatalf("expected enabled 02:00-05:00, got enabled=%v err=%v", enabled, err)
	}

	mk := func(h, m int) time.Time {
		return time.Date(2026, 12, 18, h, m, 0, 0, time.UTC)
	}
	if !w.Contains(mk(2, 0)) || !w.Contains(mk(4, 59)) || w.Contains(mk(5, 0)) || w.Contains(mk(1, 59)) {
		t.Errorf("unexpected Contains results for 02:00-05:00")
	}
	if !w.WithinPostWindowGrace(mk(5, 0), PostWindowCleanupGrace) ||
		!w.WithinPostWindowGrace(mk(5, 59), PostWindowCleanupGrace) ||
		w.WithinPostWindowGrace(mk(6, 0), PostWindowCleanupGrace) ||
		w.WithinPostWindowGrace(mk(3, 0), PostWindowCleanupGrace) {
		t.Errorf("unexpected WithinPostWindowGrace results for 02:00-05:00")
	}

	wrap, enabled, err := ParseTimeWindow("23:00-04:00")
	if err != nil || !enabled {
		t.Fatalf("expected enabled wrap window, got err=%v", err)
	}
	if !wrap.Contains(mk(23, 30)) || !wrap.Contains(mk(3, 59)) || wrap.Contains(mk(4, 0)) {
		t.Errorf("unexpected wrap Contains results")
	}
	if !wrap.WithinPostWindowGrace(mk(4, 10), PostWindowCleanupGrace) {
		t.Errorf("expected 04:10 to be within post-window grace of 23:00-04:00")
	}

	for _, off := range []string{"", "off", "NONE", "disabled", "false"} {
		_, en, pErr := ParseTimeWindow(off)
		if pErr != nil || en {
			t.Errorf("expected %q disabled without error, got en=%v err=%v", off, en, pErr)
		}
	}
	for _, bad := range []string{"02:00-02:00", "25:00-05:00", "02:00", "invalid"} {
		if _, _, pErr := ParseTimeWindow(bad); pErr == nil {
			t.Errorf("expected error for invalid window %q", bad)
		}
	}
}
