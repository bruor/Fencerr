package syncer

import (
	"context"
	"errors"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"dp2strm/pkg/models"
	"dp2strm/pkg/strm"
)

const (
	lastProxyBaseURLMetaKey     = "last_proxy_base_url"
	defaultURLRewriteChunkLimit = 2000
)

type urlMigrateLocation struct {
	itemType string
	shard    string
}

type urlMigrateTarget struct {
	itemType string
	shard    string
	absDir   string
	label    string
}

type urlMigrator struct {
	mu         sync.Mutex
	migrateAll bool
	roots      map[urlMigrateLocation]bool
	chunkLimit int
}

func (m *urlMigrator) setChunkLimit(limit int) {
	m.mu.Lock()
	m.chunkLimit = limit
	m.mu.Unlock()
}

func (m *urlMigrator) effectiveChunkLimit() int {
	m.mu.Lock()
	lim := m.chunkLimit
	m.mu.Unlock()
	if lim > 0 {
		return lim
	}
	return defaultURLRewriteChunkLimit
}

func (m *urlMigrator) scheduleFull() {
	m.mu.Lock()
	m.migrateAll = true
	m.mu.Unlock()
}

func (m *urlMigrator) scheduleRoots(locs []urlMigrateLocation) {
	if len(locs) == 0 {
		return
	}
	m.mu.Lock()
	if m.roots == nil {
		m.roots = make(map[urlMigrateLocation]bool, len(locs))
	}
	for _, loc := range locs {
		m.roots[loc] = true
	}
	m.mu.Unlock()
}

func (m *urlMigrator) hasPending() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.migrateAll || len(m.roots) > 0
}

func (m *urlMigrator) takePending() (full bool, roots []urlMigrateLocation) {
	m.mu.Lock()
	defer m.mu.Unlock()
	full = m.migrateAll
	m.migrateAll = false
	if len(m.roots) > 0 {
		roots = make([]urlMigrateLocation, 0, len(m.roots))
		for loc := range m.roots {
			roots = append(roots, loc)
		}
		m.roots = nil
	}
	return full, roots
}

// SetTestURLRewriteChunkLimit overrides the per-chunk RTM settle limit during URL migration tests.
func (s *Syncer) SetTestURLRewriteChunkLimit(limit int) {
	if s == nil {
		return
	}
	s.urlMig.setChunkLimit(limit)
}

func (s *Syncer) effectiveURLRewriteChunkLimit() int {
	return s.urlMig.effectiveChunkLimit()
}

func (s *Syncer) scheduleFullURLMigration() {
	s.urlMig.scheduleFull()
}

func (s *Syncer) scheduleShardURLMigration(locs []urlMigrateLocation) {
	s.urlMig.scheduleRoots(locs)
}

func (s *Syncer) hasPendingURLMigration() bool {
	return s.urlMig.hasPending()
}

func (s *Syncer) takePendingURLMigration() (full bool, roots []urlMigrateLocation) {
	return s.urlMig.takePending()
}

// initURLMigrationCheck compares the active Fencerr base URL against schema_meta.last_proxy_base_url
// (or samples one existing .strm per media type on first upgrade) and schedules a full shard-scoped
// zero-XC rewrite pass when a change is detected.
func (s *Syncer) initURLMigrationCheck() {
	if s == nil || s.database == nil || s.cfg == nil || strings.TrimSpace(s.cfg.OutputDir) == "" {
		return
	}
	targetBase := strm.BaseProxyURL(s.cfg)
	if targetBase == "" {
		return
	}

	storedBase, ok, _ := s.database.GetSchemaMeta(lastProxyBaseURLMetaKey)
	if ok && storedBase != "" {
		if storedBase != targetBase {
			log.Printf("[URLMigrate] Detected Fencerr URL change (%q -> %q). Scheduling shard-scoped zero-XC .strm rewrite pass...",
				storedBase, targetBase)
			s.scheduleFullURLMigration()
		}
		return
	}

	if sampleNeedsBaseURLRewrite(s.cfg.OutputDir, targetBase) {
		log.Printf("[URLMigrate] Detected existing .strm files with stale base URL (target: %q). Scheduling shard-scoped zero-XC .strm rewrite pass...",
			targetBase)
		s.scheduleFullURLMigration()
		return
	}

	_ = s.database.SetSchemaMeta(lastProxyBaseURLMetaKey, targetBase)
}

var errURLSampleFound = errors.New("sample strm found")

func sampleNeedsBaseURLRewrite(outputDir, targetBase string) bool {
	groups := [][]string{
		{
			filepath.Join(outputDir, models.ShardedBaseDirName("series")),
			filepath.Join(outputDir, models.LegacyDirName("series")),
		},
		{
			filepath.Join(outputDir, models.ShardedBaseDirName("movie")),
			filepath.Join(outputDir, models.LegacyDirName("movie")),
		},
	}

	for _, roots := range groups {
		sampled := false
		staleFound := false
		for _, root := range roots {
			if sampled {
				break
			}
			if _, err := os.Stat(root); err != nil {
				continue
			}
			wErr := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
				if err != nil || d.IsDir() {
					return nil
				}
				if !strings.HasSuffix(strings.ToLower(d.Name()), ".strm") {
					return nil
				}
				sampled = true
				if b, rErr := os.ReadFile(path); rErr == nil {
					if _, needed := strm.NeedsBaseURLRewrite(string(b), targetBase); needed {
						staleFound = true
					}
				}
				return errURLSampleFound
			})
			if errors.Is(wErr, errURLSampleFound) && staleFound {
				return true
			}
		}
	}
	return false
}

func urlMigrateTargetLabel(itemType, shard string) string {
	if shard != "" {
		return models.ShardedBaseDirName(itemType) + "/" + shard
	}
	return models.LegacyDirName(itemType)
}

func (s *Syncer) collectURLMigrationTargets(full bool, roots []urlMigrateLocation) []urlMigrateTarget {
	outputDir := s.cfg.OutputDir
	if full {
		var out []urlMigrateTarget
		for _, itemType := range []string{"series", "movie"} {
			shardBase := filepath.Join(outputDir, models.ShardedBaseDirName(itemType))
			if entries, err := os.ReadDir(shardBase); err == nil {
				var shardNames []string
				for _, ent := range entries {
					if ent.IsDir() {
						shardNames = append(shardNames, ent.Name())
					}
				}
				sort.Strings(shardNames)
				for _, sh := range shardNames {
					out = append(out, urlMigrateTarget{
						itemType: itemType,
						shard:    sh,
						absDir:   filepath.Join(shardBase, sh),
						label:    urlMigrateTargetLabel(itemType, sh),
					})
				}
			}
			legacyDir := filepath.Join(outputDir, models.LegacyDirName(itemType))
			if info, err := os.Stat(legacyDir); err == nil && info.IsDir() {
				out = append(out, urlMigrateTarget{
					itemType: itemType,
					shard:    "",
					absDir:   legacyDir,
					label:    urlMigrateTargetLabel(itemType, ""),
				})
			}
		}
		return out
	}

	seen := make(map[urlMigrateLocation]bool, len(roots))
	dedup := make([]urlMigrateLocation, 0, len(roots))
	for _, loc := range roots {
		if seen[loc] {
			continue
		}
		seen[loc] = true
		dedup = append(dedup, loc)
	}
	sort.Slice(dedup, func(i, j int) bool {
		if dedup[i].itemType != dedup[j].itemType {
			return dedup[i].itemType == "series"
		}
		return dedup[i].shard < dedup[j].shard
	})

	out := make([]urlMigrateTarget, 0, len(dedup))
	for _, loc := range dedup {
		absDir := models.ItemRootDir(outputDir, loc.itemType, loc.shard)
		if info, err := os.Stat(absDir); err != nil || !info.IsDir() {
			continue
		}
		out = append(out, urlMigrateTarget{
			itemType: loc.itemType,
			shard:    loc.shard,
			absDir:   absDir,
			label:    urlMigrateTargetLabel(loc.itemType, loc.shard),
		})
	}
	return out
}

// runPendingURLMigration executes any pending full or shard-scoped local .strm base-URL rewrite pass.
// Runs at full local disk speed when Emby RTM is OFF/unconfigured, and isolates updates one shard/location
// at a time with chunked WaitForRTMSettle pauses (zero Refresh API calls, zero XC calls) when RTM is ON.
func (s *Syncer) runPendingURLMigration(ctx context.Context) bool {
	if s == nil || s.cfg == nil || !s.hasPendingURLMigration() {
		return false
	}

	full, roots := s.takePendingURLMigration()
	targetBase := strm.BaseProxyURL(s.cfg)
	targets := s.collectURLMigrationTargets(full, roots)
	chunkLimit := s.effectiveURLRewriteChunkLimit()

	totalUpdated := 0
	touchedLocations := 0
	aborted := false

	for _, tgt := range targets {
		if ctx.Err() != nil {
			aborted = true
			break
		}
		s.WaitForVIPActivations(ctx)
		if ctx.Err() != nil {
			aborted = true
			break
		}

		rtmActive := s.embyClient != nil && s.embyClient.IsConfigured() && s.embyClient.HasRealtimeMonitor(tgt.itemType)
		locUpdated := 0
		chunkUpdated := 0
		walked := 0

		_ = filepath.WalkDir(tgt.absDir, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			if !strings.HasSuffix(strings.ToLower(d.Name()), ".strm") {
				return nil
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			walked++
			if walked%100 == 0 || s.IsVIPActivationInProgress() {
				s.WaitForVIPActivations(ctx)
				if ctx.Err() != nil {
					return ctx.Err()
				}
			}
			status, wErr := strm.RewriteSTRMBaseURL(path, targetBase)
			if wErr == nil && status == strm.STRMUpdated {
				locUpdated++
				chunkUpdated++
				totalUpdated++
				if rtmActive && chunkUpdated >= chunkLimit {
					log.Printf("[URLMigrate] Rewrote %d .strm file(s) in %s; waiting for Emby Real-Time Monitor to settle before continuing...",
						chunkUpdated, tgt.label)
					s.embyClient.WaitForRTMSettle(ctx, tgt.itemType, s.IsVIPActivationInProgress)
					s.WaitForVIPActivations(ctx)
					chunkUpdated = 0
				}
			}
			return nil
		})

		if ctx.Err() != nil {
			aborted = true
			break
		}
		if locUpdated > 0 {
			touchedLocations++
			modeLabel := "fast"
			if rtmActive {
				modeLabel = "RTM-paced"
			}
			log.Printf("[URLMigrate] Rewrote %d .strm file(s) in %s (%s, 0 XC calls).", locUpdated, tgt.label, modeLabel)
			if rtmActive && chunkUpdated > 0 {
				s.embyClient.WaitForRTMSettle(ctx, tgt.itemType, s.IsVIPActivationInProgress)
			}
		}
	}

	if aborted {
		if full {
			s.scheduleFullURLMigration()
		} else {
			s.scheduleShardURLMigration(roots)
		}
		return true
	}

	if full && s.database != nil {
		_ = s.database.SetSchemaMeta(lastProxyBaseURLMetaKey, targetBase)
	}
	if totalUpdated > 0 {
		log.Printf("[URLMigrate] Completed shard-scoped .strm URL rewrite to %q (%d file(s) updated across %d location(s), 0 XC calls).",
			targetBase, totalUpdated, touchedLocations)
	}
	return true
}
