package syncer

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"dp2strm/pkg/db"
	"dp2strm/pkg/models"
	"dp2strm/pkg/nfo"
	"dp2strm/pkg/sanitizer"
	"dp2strm/pkg/strm"
)

// safeRemoveUnderDir removes targetPath only if it resolves strictly inside baseDir
// (never baseDir itself and never via ".." traversal or symlink escape).
func safeRemoveUnderDir(baseDir, targetPath string) (bool, error) {
	if strings.TrimSpace(baseDir) == "" || strings.TrimSpace(targetPath) == "" {
		return false, nil
	}
	cleanBase := filepath.Clean(baseDir)
	cleanTarget := filepath.Clean(targetPath)
	if absBase, err := filepath.Abs(cleanBase); err == nil {
		cleanBase = absBase
	}
	if absTarget, err := filepath.Abs(cleanTarget); err == nil {
		cleanTarget = absTarget
	}
	rel, err := filepath.Rel(cleanBase, cleanTarget)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		errOut := fmt.Errorf("refusing unsafe deletion of %q outside base %q", targetPath, baseDir)
		log.Printf("[Safety] %v", errOut)
		return false, errOut
	}
	if _, statErr := os.Stat(cleanTarget); statErr != nil {
		if os.IsNotExist(statErr) {
			return false, nil
		}
		return false, statErr
	}
	if rmErr := os.RemoveAll(cleanTarget); rmErr != nil {
		return false, rmErr
	}
	return true, nil
}

// ensureCanonicalFolder ensures the canonical item directory exists under rootDir,
// migrating any non-ID legacy folders or stale currentFolder cleanly without leaving duplicates.
func ensureCanonicalFolder(rootDir, canonicalFolder, currentFolder, title string, year int) (finalDir string, migrated bool) {
	canonicalDir := filepath.Join(rootDir, canonicalFolder)
	candidates := sanitizer.GetLegacyFolderCandidates(title, year)
	if currentFolder != "" && currentFolder != canonicalFolder {
		candidates = append(candidates, currentFolder)
	}

	if _, err := os.Stat(canonicalDir); err == nil {
		for _, cand := range candidates {
			candDir := filepath.Join(rootDir, cand)
			if candDir != canonicalDir {
				if removed, rErr := safeRemoveUnderDir(rootDir, candDir); rErr == nil && removed {
					log.Printf("[Writer] Purged obsolete duplicate directory %q (canonical %q exists)", cand, canonicalFolder)
				}
			}
		}
		return canonicalDir, false
	}

	for _, cand := range candidates {
		candDir := filepath.Join(rootDir, cand)
		if candDir != canonicalDir {
			if _, sErr := os.Stat(candDir); sErr == nil {
				if !migrated {
					if rErr := os.Rename(candDir, canonicalDir); rErr == nil {
						log.Printf("[Writer] Migrated folder: %q -> %q", cand, canonicalFolder)
						migrated = true
					}
				} else {
					_, _ = safeRemoveUnderDir(rootDir, candDir)
				}
			}
		}
	}

	_ = os.MkdirAll(canonicalDir, 0777)
	return canonicalDir, migrated
}

// MovieVariantFilename computes the canonical Emby multi-version .strm filename for a movie variant.
func MovieVariantFilename(title string, year int, variantKey, quality string) string {
	bare := sanitizer.StripYearFromTitle(title, year)
	safeBase := sanitizer.SanitizeFileName(bare)
	if safeBase == "" {
		safeBase = sanitizer.SanitizeFileName(title)
	}
	yearStr := ""
	if year > 0 {
		yearStr = fmt.Sprintf(" (%d)", year)
	}

	suffix := ""
	switch {
	case variantKey == "" || variantKey == "base":
		suffix = ""
	case variantKey == "4k" || strings.EqualFold(quality, "4K") && !strings.Contains(variantKey, "-"):
		suffix = " - 4K"
	case strings.HasPrefix(variantKey, "4k-"):
		suffix = fmt.Sprintf(" - 4K (%s)", strings.TrimPrefix(variantKey, "4k-"))
	case strings.HasPrefix(variantKey, "version"):
		suffix = fmt.Sprintf(" - Version %s", strings.TrimPrefix(variantKey, "version"))
	default:
		suffix = fmt.Sprintf(" - %s", sanitizer.SanitizeFileName(variantKey))
	}

	return fmt.Sprintf("%s%s%s.strm", safeBase, yearStr, suffix)
}

// WriteMovieFilesDetailed writes base and multi-version .strm files for a movie, prunes
// obsolete .strm files, optionally bumps mtimes when the backing upstream stream changed, and
// reports both newly created files and whether an existing folder was renamed/migrated.
func (s *Syncer) WriteMovieFilesDetailed(mst *db.MovieState, variants []*db.StreamVariant, bumpMtime bool) (newFiles int, migrated bool, err error) {
	if mst == nil {
		return 0, false, nil
	}
	cleanTitle := sanitizer.CleanTitle(mst.Title)
	canonicalFolder := sanitizer.BuildFolderName(cleanTitle, mst.Year, mst.TMDBID, mst.IMDBID)
	resolvedShard, moviesRoot, assignDB := s.resolveItemWriteRoot("movie", mst.Shard, mst.MovieID, mst.TMDBID, mst.IMDBID, canonicalFolder, mst.FolderName, cleanTitle, mst.Year)
	if assignDB && s.database != nil {
		_ = s.database.UpdateMovieShard(mst.MovieID, resolvedShard)
		mst.Shard = resolvedShard
	}

	movieDir, migrated := ensureCanonicalFolder(moviesRoot, canonicalFolder, mst.FolderName, cleanTitle, mst.Year)
	if mst.FolderName != canonicalFolder && s.database != nil {
		_ = s.database.UpdateMovieFolderName(mst.MovieID, canonicalFolder)
		mst.FolderName = canonicalFolder
	}
	if migrated {
		newFiles++
	}

	ident := strm.FormatMovieIdentifier(mst.TMDBID, mst.IMDBID, mst.MovieID)
	expectedFiles := make(map[string]bool)

	if len(variants) == 0 {
		variants = []*db.StreamVariant{{VariantKey: "base", Quality: string(models.QualityBase)}}
	}

	now := time.Now()
	for _, v := range variants {
		fname := MovieVariantFilename(cleanTitle, mst.Year, v.VariantKey, v.Quality)
		expectedFiles[fname] = true

		strmPath := filepath.Join(movieDir, fname)
		proxyURL := strm.GenerateMovieProxyURL(s.cfg, ident, v.VariantKey)
		status, wErr := strm.WriteSTRMFileDetailed(strmPath, proxyURL)
		if wErr != nil {
			log.Printf("[Writer] Error writing movie STRM %s: %v", strmPath, wErr)
			continue
		}
		if status == strm.STRMCreated {
			newFiles++
		} else if bumpMtime {
			_ = os.Chtimes(strmPath, now, now)
		}
	}

	// Prune obsolete .strm files in the movie folder (plus any legacy movie .nfo files)
	if entries, rErr := os.ReadDir(movieDir); rErr == nil {
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			name := entry.Name()
			if strings.HasSuffix(name, ".strm") && !expectedFiles[name] {
				_ = os.Remove(filepath.Join(movieDir, name))
			} else if strings.HasSuffix(name, ".nfo") {
				_ = os.Remove(filepath.Join(movieDir, name))
			}
		}
	}

	return newFiles, migrated, nil
}

// WriteMovieFiles writes base and multi-version .strm files for a movie, prunes obsolete .strm files,
// and optionally bumps mtimes when the backing upstream stream changed.
func (s *Syncer) WriteMovieFiles(mst *db.MovieState, variants []*db.StreamVariant, bumpMtime bool) (newFiles int, err error) {
	newFiles, _, err = s.WriteMovieFilesDetailed(mst, variants, bumpMtime)
	return newFiles, err
}

// WriteSeriesShellDetailed writes the lightweight Pass 1 Season 01 S01E01 activation placeholder
// and user-friendly instructional NFO for an unactivated TV series, also reporting whether an
// existing folder was renamed/migrated.
func (s *Syncer) WriteSeriesShellDetailed(st *db.SeriesState) (newFiles int, migrated bool, err error) {
	if st == nil {
		return 0, false, nil
	}
	cleanTitle := sanitizer.CleanTitle(st.Title)
	canonicalFolder := sanitizer.BuildFolderName(cleanTitle, st.Year, st.TMDBID, st.IMDBID)
	resolvedShard, tvRoot, assignDB := s.resolveItemWriteRoot("series", st.Shard, st.SeriesID, st.TMDBID, st.IMDBID, canonicalFolder, st.FolderName, cleanTitle, st.Year)
	if assignDB && s.database != nil {
		_ = s.database.UpdateSeriesShard(st.SeriesID, resolvedShard)
		st.Shard = resolvedShard
	}

	seriesDir, migrated := ensureCanonicalFolder(tvRoot, canonicalFolder, st.FolderName, cleanTitle, st.Year)
	if st.FolderName != canonicalFolder && s.database != nil {
		_ = s.database.UpdateSeriesFolderName(st.SeriesID, canonicalFolder)
		st.FolderName = canonicalFolder
	}
	if migrated {
		newFiles++
	}

	// Clean any legacy pre-v1 Specials S00E99 placeholder or legacy tvshow.nfo
	cleanLegacySpecialsPlaceholder(seriesDir)
	_ = os.Remove(filepath.Join(seriesDir, "tvshow.nfo"))

	season1Dir := filepath.Join(seriesDir, "Season 01")
	safeShow := sanitizer.SanitizeFileName(cleanTitle)
	actStrmPath := filepath.Join(season1Dir, fmt.Sprintf("%s - S01E01.strm", safeShow))
	actNFOPath := filepath.Join(season1Dir, fmt.Sprintf("%s - S01E01.nfo", safeShow))

	ident := strm.FormatSeriesIdentifier(st.TMDBID, st.IMDBID, st.SeriesID)
	actURL := strm.GenerateSeriesProxyURL(s.cfg, ident, models.ActivationSeasonNumber, models.ActivationEpisodeNumber, "base")

	status, wErr := strm.WriteSTRMFileDetailed(actStrmPath, actURL)
	if wErr != nil {
		return newFiles, migrated, wErr
	}
	if status == strm.STRMCreated {
		newFiles++
	}

	_, _ = nfo.WriteActivationEpisodeNFO(actNFOPath, cleanTitle)
	return newFiles, migrated, nil
}

// WriteSeriesShell writes the lightweight Pass 1 Season 01 S01E01 activation placeholder
// and user-friendly instructional NFO for an unactivated TV series.
func (s *Syncer) WriteSeriesShell(st *db.SeriesState) (newFiles int, err error) {
	newFiles, _, err = s.WriteSeriesShellDetailed(st)
	return newFiles, err
}

// WriteActivatedSeriesFilesDetailed writes real episode .strm files for an activated series,
// cleans temporary activation NFOs and obsolete episode files, bumps mtimes for changed streams,
// and returns both the count and relative Season/episode paths of newly created files.
func (s *Syncer) WriteActivatedSeriesFilesDetailed(st *db.SeriesState, episodes []models.Episode, changedEpKeys map[string]bool) (newEpisodes int, createdRelPaths []string, err error) {
	if st == nil || len(episodes) == 0 {
		return 0, nil, nil
	}
	tvRoot := models.ItemRootDir(s.cfg.OutputDir, "series", st.Shard)
	cleanTitle := sanitizer.CleanTitle(st.Title)
	canonicalFolder := sanitizer.BuildFolderName(cleanTitle, st.Year, st.TMDBID, st.IMDBID)

	seriesDir, _ := ensureCanonicalFolder(tvRoot, canonicalFolder, st.FolderName, cleanTitle, st.Year)
	if st.FolderName != canonicalFolder && s.database != nil {
		_ = s.database.UpdateSeriesFolderName(st.SeriesID, canonicalFolder)
		st.FolderName = canonicalFolder
	}

	_ = os.Remove(filepath.Join(seriesDir, "tvshow.nfo"))
	cleanLegacySpecialsPlaceholder(seriesDir)

	// Remove Season 01 activation NFO placeholders (and any pending-cleanup legacy copy NFO if activated mid-reshard)
	season1Dir := filepath.Join(seriesDir, "Season 01")
	if entries, rErr := os.ReadDir(season1Dir); rErr == nil {
		for _, entry := range entries {
			if strings.HasSuffix(entry.Name(), ".nfo") && strings.Contains(entry.Name(), "S01E01") {
				_ = os.Remove(filepath.Join(season1Dir, entry.Name()))
			}
		}
	}
	if st.LegacyPath != "" && !filepath.IsAbs(st.LegacyPath) {
		legacyS1 := filepath.Join(s.cfg.OutputDir, st.LegacyPath, "Season 01")
		if entries, rErr := os.ReadDir(legacyS1); rErr == nil {
			for _, entry := range entries {
				if strings.HasSuffix(entry.Name(), ".nfo") && strings.Contains(entry.Name(), "S01E01") {
					_ = os.Remove(filepath.Join(legacyS1, entry.Name()))
				}
			}
		}
	}

	hasRealSpecials := false
	hasS01E01 := false
	expectedBySeasonDir := make(map[string]map[string]bool)

	ident := strm.FormatSeriesIdentifier(st.TMDBID, st.IMDBID, st.SeriesID)
	safeShow := sanitizer.SanitizeFileName(cleanTitle)
	now := time.Now()

	for _, ep := range episodes {
		if ep.SeasonNumber == 0 {
			hasRealSpecials = true
		}
		if ep.SeasonNumber == 1 && ep.EpisodeNumber == 1 {
			hasS01E01 = true
		}

		seasonFolder := fmt.Sprintf("Season %02d", ep.SeasonNumber)
		seasonDir := filepath.Join(seriesDir, seasonFolder)
		fname := fmt.Sprintf("%s - S%02dE%02d.strm", safeShow, ep.SeasonNumber, ep.EpisodeNumber)
		strmPath := filepath.Join(seasonDir, fname)

		if expectedBySeasonDir[seasonFolder] == nil {
			expectedBySeasonDir[seasonFolder] = make(map[string]bool)
		}
		expectedBySeasonDir[seasonFolder][fname] = true

		proxyURL := strm.GenerateSeriesProxyURL(s.cfg, ident, ep.SeasonNumber, ep.EpisodeNumber, "base")
		status, wErr := strm.WriteSTRMFileDetailed(strmPath, proxyURL)
		if wErr != nil {
			log.Printf("[Writer] Error writing episode STRM %s: %v", strmPath, wErr)
			continue
		}
		if status == strm.STRMCreated {
			newEpisodes++
			createdRelPaths = append(createdRelPaths, filepath.Join(seasonFolder, fname))
		} else if changedEpKeys != nil && changedEpKeys[fmt.Sprintf("%d:%d", ep.SeasonNumber, ep.EpisodeNumber)] {
			_ = os.Chtimes(strmPath, now, now)
		}
	}

	if !hasRealSpecials {
		if rem, err := os.ReadDir(filepath.Join(seriesDir, "Specials")); err == nil && len(rem) == 0 {
			_ = os.Remove(filepath.Join(seriesDir, "Specials"))
		}
	}

	// Clean temporary Season 01 S01E01 placeholder if show only has Season 2+
	if !hasS01E01 {
		if entries, rErr := os.ReadDir(season1Dir); rErr == nil {
			for _, entry := range entries {
				if strings.Contains(entry.Name(), "S01E01") {
					_ = os.Remove(filepath.Join(season1Dir, entry.Name()))
				}
			}
		}
		if rem, err := os.ReadDir(season1Dir); err == nil && len(rem) == 0 {
			_ = os.Remove(season1Dir)
		}
	}

	// Prune obsolete episode .strm files inside existing Season directories
	if topEntries, rErr := os.ReadDir(seriesDir); rErr == nil {
		for _, dirEntry := range topEntries {
			if !dirEntry.IsDir() || !strings.HasPrefix(dirEntry.Name(), "Season ") {
				continue
			}
			sDir := filepath.Join(seriesDir, dirEntry.Name())
			expected := expectedBySeasonDir[dirEntry.Name()]
			if epEntries, eErr := os.ReadDir(sDir); eErr == nil {
				for _, epEntry := range epEntries {
					if epEntry.IsDir() {
						continue
					}
					if strings.HasSuffix(epEntry.Name(), ".strm") && (expected == nil || !expected[epEntry.Name()]) {
						_ = os.Remove(filepath.Join(sDir, epEntry.Name()))
					} else if strings.HasSuffix(epEntry.Name(), ".nfo") {
						_ = os.Remove(filepath.Join(sDir, epEntry.Name()))
					}
				}
			}
			if rem, err := os.ReadDir(sDir); err == nil && len(rem) == 0 {
				_ = os.Remove(sDir)
			}
		}
	}

	return newEpisodes, createdRelPaths, nil
}

// WriteActivatedSeriesFiles writes real episode .strm files for an activated series,
// cleans temporary activation NFOs and obsolete episode files, and bumps mtimes for changed streams.
func (s *Syncer) WriteActivatedSeriesFiles(st *db.SeriesState, episodes []models.Episode, changedEpKeys map[string]bool) (newEpisodes int, err error) {
	newEpisodes, _, err = s.WriteActivatedSeriesFilesDetailed(st, episodes, changedEpKeys)
	return newEpisodes, err
}

func cleanLegacySpecialsPlaceholder(seriesDir string) {
	specialsDir := filepath.Join(seriesDir, "Specials")
	entries, err := os.ReadDir(specialsDir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if strings.Contains(entry.Name(), "Activate Series") || strings.Contains(entry.Name(), "S00E99") {
			_ = os.Remove(filepath.Join(specialsDir, entry.Name()))
		}
	}
	if rem, err := os.ReadDir(specialsDir); err == nil && len(rem) == 0 {
		_ = os.Remove(specialsDir)
	}
}
