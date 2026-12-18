package models

import (
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// Library directory names and sharding defaults.
const (
	LegacyMoviesDir           = "Movies"
	LegacyTVDir               = "TV Shows"
	ShardedMoviesDir          = "Movie Shards"
	ShardedTVDir              = "TV Shards"
	DefaultShardMigrateWindow = "02:00-05:00"
	ShardCountAuto            = -1
	ShardCountDisabled        = 0
	MaxShardCount             = 256
	PostWindowCleanupGrace    = 60 * time.Minute

	inotifyMaxUserInstancesPath = "/proc/sys/fs/inotify/max_user_instances"
)

// IsValidShardCount reports whether n is a supported power-of-2 shard count (2..256).
func IsValidShardCount(n int) bool {
	return n >= 2 && n <= MaxShardCount && (n&(n-1)) == 0
}

// ShardNames returns zero-padded shard directory names ("00", "01", ..., count-1).
func ShardNames(count int) []string {
	if count <= 0 {
		return nil
	}
	names := make([]string, count)
	for i := 0; i < count; i++ {
		names[i] = fmt.Sprintf("%02d", i)
	}
	return names
}

// ComputeShard deterministically hashes an item into a zero-padded shard bucket ("00"..shardCount-1).
// Because shardCount is a power of 2, expanding N -> 2N keeps 50% of already-sharded items in place.
func ComputeShard(itemType string, itemID int, tmdbID, imdbID, title string, year, shardCount int) string {
	if shardCount <= 0 {
		return ""
	}
	trimmedTMDB := strings.TrimSpace(tmdbID)
	trimmedIMDB := strings.ToLower(strings.TrimSpace(imdbID))
	trimmedTitle := strings.ToLower(strings.TrimSpace(title))

	var key string
	switch {
	case trimmedTMDB != "" && trimmedTMDB != "0":
		key = "tmdb:" + trimmedTMDB
	case trimmedIMDB != "":
		key = "imdb:" + trimmedIMDB
	case trimmedTitle != "":
		key = fmt.Sprintf("%s:%s:%d", itemType, trimmedTitle, year)
	default:
		key = fmt.Sprintf("%s:id:%d", itemType, itemID)
	}

	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	idx := int(h.Sum64() % uint64(shardCount))
	return fmt.Sprintf("%02d", idx)
}

// LegacyDirName returns the legacy flat library folder name ("Movies" or "TV Shows").
func LegacyDirName(itemType string) string {
	if itemType == "series" {
		return LegacyTVDir
	}
	return LegacyMoviesDir
}

// ShardedBaseDirName returns the sharded container folder name ("Movie Shards" or "TV Shards").
func ShardedBaseDirName(itemType string) string {
	if itemType == "series" {
		return ShardedTVDir
	}
	return ShardedMoviesDir
}

// ItemRootDir resolves the root directory holding an item folder:
// `<outputDir>/Movies` or `<outputDir>/TV Shows` when shard == "",
// or `<outputDir>/Movie Shards/<shard>` / `<outputDir>/TV Shards/<shard>` when sharded.
func ItemRootDir(outputDir, itemType, shard string) string {
	trimmedShard := strings.TrimSpace(shard)
	if trimmedShard == "" {
		return filepath.Join(outputDir, LegacyDirName(itemType))
	}
	return filepath.Join(outputDir, ShardedBaseDirName(itemType), trimmedShard)
}

// ItemFolderDir returns the full on-disk path for an item's folder.
func ItemFolderDir(outputDir, itemType, shard, folderName string) string {
	return filepath.Join(ItemRootDir(outputDir, itemType, shard), folderName)
}

// ItemRelFolderPath returns the path relative to OutputDir (e.g. "Movies/<folder>" or "TV Shards/03/<folder>").
func ItemRelFolderPath(itemType, shard, folderName string) string {
	if strings.TrimSpace(folderName) == "" {
		return ""
	}
	trimmedShard := strings.TrimSpace(shard)
	if trimmedShard == "" {
		return filepath.Join(LegacyDirName(itemType), folderName)
	}
	return filepath.Join(ShardedBaseDirName(itemType), trimmedShard, folderName)
}

// ReadInotifyMaxUserInstances reads Linux's fs.inotify.max_user_instances sysctl when available.
func ReadInotifyMaxUserInstances() (int, bool) {
	b, err := os.ReadFile(inotifyMaxUserInstancesPath)
	if err != nil {
		return 0, false
	}
	n, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil || n <= 0 {
		return 0, false
	}
	return n, true
}

// RecommendShardCountForInotify picks a power-of-2 shard count (16/32/64) that leaves headroom
// for up to two Emby servers on the same Linux host.
func RecommendShardCountForInotify(maxUserInstances int, ok bool) int {
	if !ok || maxUserInstances < 256 {
		return 16
	}
	if maxUserInstances < 512 {
		return 32
	}
	return 64
}

// EstimatedInotifyInstancesPerEmby estimates FileSystemWatcher instances needed per Emby server
// for the given shard count (Movies + TV shards + 2 legacy roots + ~8 Emby internal instances).
func EstimatedInotifyInstancesPerEmby(shardCount int) int {
	if shardCount <= 0 {
		return 10
	}
	return 2*shardCount + 10
}

// TimeWindow represents a daily wall-clock interval [StartMin, EndMin) in minutes from midnight.
type TimeWindow struct {
	StartMin int
	EndMin   int
}

// ParseTimeWindow parses "HH:MM-HH:MM" windows (or disables on empty/"off"/"none"/"disabled"/"false").
func ParseTimeWindow(raw string) (TimeWindow, bool, error) {
	trimmed := strings.TrimSpace(raw)
	switch strings.ToLower(trimmed) {
	case "", "off", "none", "disabled", "false":
		return TimeWindow{}, false, nil
	}

	parts := strings.Split(trimmed, "-")
	if len(parts) != 2 {
		return TimeWindow{}, false, fmt.Errorf("expected HH:MM-HH:MM, got %q", raw)
	}

	startMin, err := parseClockMinutes(parts[0])
	if err != nil {
		return TimeWindow{}, false, fmt.Errorf("invalid start time in %q: %w", raw, err)
	}
	endMin, err := parseClockMinutes(parts[1])
	if err != nil {
		return TimeWindow{}, false, fmt.Errorf("invalid end time in %q: %w", raw, err)
	}
	if startMin == endMin {
		return TimeWindow{}, false, fmt.Errorf("start and end time cannot be identical in %q", raw)
	}

	return TimeWindow{StartMin: startMin, EndMin: endMin}, true, nil
}

func parseClockMinutes(s string) (int, error) {
	p := strings.TrimSpace(s)
	parts := strings.Split(p, ":")
	if len(parts) != 2 || len(parts[1]) != 2 {
		return 0, fmt.Errorf("expected HH:MM")
	}
	h, hErr := strconv.Atoi(parts[0])
	m, mErr := strconv.Atoi(parts[1])
	if hErr != nil || mErr != nil || h < 0 || h > 24 || m < 0 || m > 59 || (h == 24 && m != 0) {
		return 0, fmt.Errorf("invalid clock time %q", p)
	}
	return h*60 + m, nil
}

// Contains reports whether t (interpreted in its own timezone) falls inside [StartMin, EndMin).
func (w TimeWindow) Contains(t time.Time) bool {
	if w.StartMin == w.EndMin {
		return false
	}
	cur := t.Hour()*60 + t.Minute()
	if w.StartMin < w.EndMin {
		return cur >= w.StartMin && cur < w.EndMin
	}
	// Overnight wrap (e.g. 23:00-04:00)
	return cur >= w.StartMin || cur < w.EndMin
}

// WithinPostWindowGrace reports whether t is outside the window but within grace after EndMin.
func (w TimeWindow) WithinPostWindowGrace(t time.Time, grace time.Duration) bool {
	if w.StartMin == w.EndMin || grace <= 0 || w.Contains(t) {
		return false
	}
	graceMin := int(grace / time.Minute)
	if graceMin <= 0 {
		return false
	}
	cur := t.Hour()*60 + t.Minute()
	end := w.EndMin % 1440
	elapsed := (cur - end + 1440) % 1440
	return elapsed < graceMin
}
