package proxy

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/http/pprof"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"dp2strm/pkg/db"
	"dp2strm/pkg/emby"
	"dp2strm/pkg/models"
	"dp2strm/pkg/sanitizer"
	"dp2strm/pkg/source/xc"
)

type activationFlight struct {
	wg  sync.WaitGroup
	err error
}

// Server serves on-demand .strm 302 playback redirects, single-flight series
// activation, Emby playback observation, and admin/debug endpoints.
type Server struct {
	cfg                 *models.Config
	database            *db.DB
	onActivation        func(seriesID int) error
	onMovieRediscovery  func(movieID int) (int, string, error)
	onSeriesRediscovery func(seriesID int) (int, error)
	onPlaybackStarted   func(emby.PlaybackEvent)
	onSync              func() error
	embyStatusFn        func() map[string]any
	shardStatusFn       func() map[string]any

	httpServer *http.Server

	activeMu     sync.Mutex
	activeSeries map[int]*activationFlight
}

// NewServer constructs a new HTTP playback proxy server.
func NewServer(cfg *models.Config, database *db.DB, onActivation func(seriesID int) error) *Server {
	return &Server{
		cfg:          cfg,
		database:     database,
		onActivation: onActivation,
		activeSeries: make(map[int]*activationFlight),
	}
}

func (s *Server) SetMovieRediscoveryCallback(cb func(movieID int) (int, string, error)) {
	s.onMovieRediscovery = cb
}

func (s *Server) SetSeriesRediscoveryCallback(cb func(seriesID int) (int, error)) {
	s.onSeriesRediscovery = cb
}

func (s *Server) SetPlaybackCallback(cb func(emby.PlaybackEvent)) {
	s.onPlaybackStarted = cb
}

func (s *Server) SetSyncCallback(cb func() error) {
	s.onSync = cb
}

func (s *Server) SetEmbyStatusCallback(cb func() map[string]any) {
	s.embyStatusFn = cb
}

func (s *Server) SetShardStatusCallback(cb func() map[string]any) {
	s.shardStatusFn = cb
}

// Handler builds and returns the HTTP mux with admin auth applied to management endpoints.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/play/movie/", s.handleMoviePlay)
	mux.HandleFunc("/play/series/", s.handleSeriesPlay)

	mux.HandleFunc("/sync", s.requireAdminAuth(s.handleSyncTrigger))
	mux.HandleFunc("/stage", s.requireAdminAuth(s.handleSyncTrigger))
	mux.HandleFunc("/status", s.requireAdminAuth(s.handleStatus))
	mux.HandleFunc("/debug/logs", s.requireAdminAuth(s.handleDebugLogs))
	mux.HandleFunc("/debug/queue", s.requireAdminAuth(s.handleDebugQueue))
	mux.HandleFunc("/debug/pprof/", s.requireAdminAuth(pprof.Index))
	mux.HandleFunc("/debug/pprof/cmdline", s.requireAdminAuth(pprof.Cmdline))
	mux.HandleFunc("/debug/pprof/profile", s.requireAdminAuth(pprof.Profile))
	mux.HandleFunc("/debug/pprof/symbol", s.requireAdminAuth(pprof.Symbol))
	mux.HandleFunc("/debug/pprof/trace", s.requireAdminAuth(pprof.Trace))

	return mux
}

// Start starts the HTTP listener on the configured Port in a background goroutine.
func (s *Server) Start() {
	port := 8080
	if s.cfg != nil && s.cfg.Port > 0 {
		port = s.cfg.Port
	}
	s.httpServer = &http.Server{
		Addr:              fmt.Sprintf(":%d", port),
		Handler:           s.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("[Proxy] HTTP playback proxy listening on :%d", port)
		if err := s.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("[Proxy] HTTP server error: %v", err)
		}
	}()
}

// Stop gracefully shuts down the HTTP proxy server.
func (s *Server) Stop(ctx context.Context) error {
	if s.httpServer == nil {
		return nil
	}
	return s.httpServer.Shutdown(ctx)
}

func (s *Server) requireAdminAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		expected := ""
		if s.cfg != nil {
			expected = strings.TrimSpace(s.cfg.AdminToken)
		}
		if expected == "" {
			next(w, r)
			return
		}

		provided := strings.TrimSpace(r.Header.Get("X-Admin-Token"))
		if provided == "" {
			authHdr := strings.TrimSpace(r.Header.Get("Authorization"))
			if len(authHdr) > 7 && strings.EqualFold(authHdr[:7], "Bearer ") {
				provided = strings.TrimSpace(authHdr[7:])
			}
		}

		if len(provided) != len(expected) || subtle.ConstantTimeCompare([]byte(provided), []byte(expected)) != 1 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "unauthorized"})
			return
		}

		next(w, r)
	}
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if s.database == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "unhealthy", "database": "disconnected"})
		return
	}
	pingCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.database.PingContext(pingCtx); err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "unhealthy", "database": "error"})
		return
	}
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok", "database": "connected"})
}

func (s *Server) handleSyncTrigger(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if s.onSync == nil {
		http.Error(w, "Sync callback not registered", http.StatusServiceUnavailable)
		return
	}

	go func() {
		if err := s.onSync(); err != nil {
			if strings.Contains(err.Error(), "already in progress") {
				log.Printf("[Proxy] Triggered catalog staging skipped: %v", err)
				return
			}
			log.Printf("[Proxy] Triggered catalog staging failed: %v", err)
		}
	}()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"status":  "accepted",
		"message": "Catalog staging pass started",
	})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if s.database == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}

	movies, _ := s.database.GetAllMovieStates()
	series, _ := s.database.GetAllSeriesStates()
	stats, _ := s.database.GetDetailedQueueStats()
	activatedCount := 0
	for _, st := range series {
		if st.IsActivated {
			activatedCount++
		}
	}

	skimmarrConfigured := false
	if s.cfg != nil && strings.TrimSpace(s.cfg.SkimmarrURL) != "" {
		skimmarrConfigured = true
	}

	payload := map[string]any{
		"status":              "ok",
		"movies_total":        len(movies),
		"series_total":        len(series),
		"series_activated":    activatedCount,
		"skimmarr_configured": skimmarrConfigured,
		"queue": map[string]any{
			"pending":            stats.Pending,
			"in_progress":        stats.InProgress,
			"failed":             stats.Failed,
			"movie_adds":         stats.MovieAdds,
			"movie_reconciles":   stats.MovieReconciles,
			"movie_deletes":      stats.MovieDeletes,
			"series_adds":        stats.SeriesAdds,
			"series_updates":     stats.SeriesUpdates,
			"series_reconciles":  stats.SeriesReconciles,
			"series_activations": stats.SeriesActivations,
			"series_deletes":     stats.SeriesDeletes,
		},
	}
	if s.embyStatusFn != nil {
		payload["emby"] = s.embyStatusFn()
	}
	if s.shardStatusFn != nil {
		payload["sharding"] = s.shardStatusFn()
	}
	_ = json.NewEncoder(w).Encode(payload)
}

func (s *Server) handleDebugQueue(w http.ResponseWriter, r *http.Request) {
	if s.database == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}
	limit := 50
	if rawLimit := r.URL.Query().Get("limit"); rawLimit != "" {
		if parsed, err := strconv.Atoi(rawLimit); err == nil && parsed > 0 && parsed <= 500 {
			limit = parsed
		}
	}
	statusFilter := strings.TrimSpace(r.URL.Query().Get("status"))
	stats, _ := s.database.GetDetailedQueueStats()
	tasks, _ := s.database.GetRecentQueueTasks(limit, statusFilter)

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"stats": stats,
		"tasks": tasks,
	})
}

func (s *Server) handleDebugLogs(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if rawLimit := r.URL.Query().Get("limit"); rawLimit != "" {
		if parsed, err := strconv.Atoi(rawLimit); err == nil && parsed > 0 && parsed <= 1000 {
			limit = parsed
		}
	}

	lines := GlobalLogBuffer.GetLogs()
	if len(lines) > limit {
		lines = lines[len(lines)-limit:]
	}
	if strings.Contains(r.Header.Get("Accept"), "application/json") || r.URL.Query().Get("format") == "json" {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"logs": lines})
		return
	}

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	for _, line := range lines {
		_, _ = fmt.Fprintln(w, strings.TrimRight(line, "\r\n"))
	}
}

func (s *Server) format302TargetWithNext(targetURL string, nextURLs []string) string {
	return s.format302Target(targetURL, nextURLs, nil)
}

type skimmarrMetadata struct {
	MediaType    string
	Title        string
	Year         int
	Season       int
	Episode      int
	SeriesID     string
	Quality      string
	NextEpisodes []string
}

func truncateRunes(val string, maxRunes int) string {
	if maxRunes <= 0 || val == "" {
		return ""
	}
	runes := []rune(val)
	if len(runes) <= maxRunes {
		return val
	}
	return strings.TrimSpace(string(runes[:maxRunes]))
}

func normalizeSkimmarrTitle(raw string, year int) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	clean := sanitizer.StripYearFromTitle(sanitizer.CleanTitle(trimmed), year)
	if clean == "" {
		clean = sanitizer.CleanTitle(trimmed)
	}
	return truncateRunes(strings.TrimSpace(clean), 160)
}

func formatSkimmarrSeriesID(seriesID int, tmdbID, imdbID string) string {
	if tid := strings.TrimSpace(tmdbID); tid != "" && tid != "0" {
		return "tmdb:" + tid
	}
	if iid := strings.TrimSpace(imdbID); iid != "" {
		return "imdb:" + iid
	}
	if seriesID > 0 {
		return "xc:" + strconv.Itoa(seriesID)
	}
	return ""
}

func normalizeSkimmarrQuality(quality, variantKey string) string {
	q := strings.ToLower(strings.TrimSpace(quality))
	vk := strings.ToLower(strings.TrimSpace(variantKey))
	if q == "4k" || vk == "4k" || strings.HasPrefix(vk, "4k-") {
		return "4k"
	}
	if q != "" {
		return q
	}
	if vk == "base" || strings.HasPrefix(vk, "version") {
		return "base"
	}
	return ""
}

func (s *Server) format302Target(targetURL string, nextURLs []string, meta *skimmarrMetadata) string {
	skimmarrBase := ""
	xcUser := ""
	if s.cfg != nil {
		skimmarrBase = strings.TrimRight(strings.TrimSpace(s.cfg.SkimmarrURL), "/")
		xcUser = strings.TrimSpace(s.cfg.XCUser)
	}
	if skimmarrBase == "" {
		return targetURL
	}

	var b strings.Builder
	b.WriteString(skimmarrBase)
	b.WriteString("/stream?url=")
	b.WriteString(url.QueryEscape(targetURL))
	if xcUser != "" {
		b.WriteString("&user=")
		b.WriteString(url.QueryEscape(xcUser))
	}
	for _, nextURL := range nextURLs {
		if strings.TrimSpace(nextURL) != "" {
			b.WriteString("&next_url=")
			b.WriteString(url.QueryEscape(nextURL))
		}
	}
	if meta != nil {
		if meta.MediaType != "" {
			b.WriteString("&media_type=")
			b.WriteString(url.QueryEscape(meta.MediaType))
		}
		if title := strings.TrimSpace(meta.Title); title != "" {
			b.WriteString("&title=")
			b.WriteString(url.QueryEscape(truncateRunes(title, 160)))
		}
		if meta.Year > 0 {
			b.WriteString("&year=")
			b.WriteString(strconv.Itoa(meta.Year))
		}
		if meta.MediaType == "series" && (meta.Season > 0 || meta.Episode > 0) {
			b.WriteString("&season=")
			b.WriteString(strconv.Itoa(meta.Season))
			b.WriteString("&episode=")
			b.WriteString(strconv.Itoa(meta.Episode))
		}
		if sid := strings.TrimSpace(meta.SeriesID); sid != "" {
			b.WriteString("&series_id=")
			b.WriteString(url.QueryEscape(sid))
		}
		if q := strings.TrimSpace(meta.Quality); q != "" {
			b.WriteString("&quality=")
			b.WriteString(url.QueryEscape(q))
		}
		for _, nextEp := range meta.NextEpisodes {
			if strings.TrimSpace(nextEp) != "" {
				b.WriteString("&next_ep=")
				b.WriteString(url.QueryEscape(nextEp))
			}
		}
	}
	return b.String()
}

func (s *Server) waitForSeriesActivation(seriesID int) (err error) {
	if s.onActivation == nil {
		return nil
	}

	s.activeMu.Lock()
	if flight, exists := s.activeSeries[seriesID]; exists {
		s.activeMu.Unlock()
		log.Printf("[Proxy] Coalescing duplicate activation request for Series ID %d onto active in-flight fetch...", seriesID)
		flight.wg.Wait()
		return flight.err
	}

	flight := &activationFlight{}
	flight.wg.Add(1)
	s.activeSeries[seriesID] = flight
	s.activeMu.Unlock()

	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("series activation panic for ID %d: %v", seriesID, r)
			flight.err = err
			log.Printf("[Proxy] %v", err)
		} else {
			flight.err = err
		}
		flight.wg.Done()
		s.activeMu.Lock()
		delete(s.activeSeries, seriesID)
		s.activeMu.Unlock()
	}()

	err = s.onActivation(seriesID)
	return err
}

// resolveVariantURL dynamically builds the live XC playback URL from current Server config
// and StreamID when available (so host/credential changes take effect immediately), and
// rejects stale v1 Dispatcharr /proxy/vod/ URLs that cannot resolve outside Dispatcharr's docker network.
func (s *Server) resolveVariantURL(itemType, streamID, containerExt, fallbackURL string) string {
	if s.cfg != nil && s.cfg.GetPlaybackBaseURL() != "" && s.cfg.XCUser != "" && s.cfg.XCPassword != "" {
		if id, err := strconv.Atoi(strings.TrimSpace(streamID)); err == nil && id > 0 {
			if itemType == "movie" {
				return xc.BuildMovieURL(s.cfg.GetPlaybackBaseURL(), s.cfg.XCUser, s.cfg.XCPassword, id, containerExt)
			}
			return xc.BuildEpisodeURL(s.cfg.GetPlaybackBaseURL(), s.cfg.XCUser, s.cfg.XCPassword, id, containerExt)
		}
	}
	if strings.Contains(fallbackURL, "/proxy/vod/") {
		return ""
	}
	return fallbackURL
}

func (s *Server) handleMoviePlay(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/play/movie/")
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) < 1 || parts[0] == "" {
		http.Error(w, "Invalid movie path", http.StatusBadRequest)
		return
	}

	ident := parts[0]
	variantKey := "base"
	if len(parts) >= 2 && parts[1] != "" {
		variantKey = parts[1]
	}

	if s.database == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}

	movieID, _, err := s.database.GetMovieIDByIdentifier(ident)
	if err != nil || movieID <= 0 {
		http.Error(w, fmt.Sprintf("Unknown movie identifier %q", ident), http.StatusNotFound)
		return
	}

	mst, _ := s.database.GetMovieState(movieID)
	var rediscoveredURL string
	if mst != nil && mst.DeletedAt != nil && s.onMovieRediscovery != nil {
		newID, newURL, rErr := s.onMovieRediscovery(movieID)
		if rErr != nil {
			log.Printf("[Proxy] Soft-deleted Movie ID %d rediscovery failed: %v", movieID, rErr)
			http.Error(w, "Movie unavailable upstream", http.StatusNotFound)
			return
		}
		if newID > 0 {
			movieID = newID
			mst, _ = s.database.GetMovieState(movieID)
		}
		rediscoveredURL = newURL
	}

	effKey := variantKey
	sv, _ := s.database.GetMovieStreamVariant(movieID, variantKey)
	if sv == nil && variantKey != "base" {
		effKey = "base"
		sv, _ = s.database.GetMovieStreamVariant(movieID, "base")
	}

	targetURL := rediscoveredURL
	containerExt := "mkv"
	quality := string(models.QualityBase)
	if sv != nil {
		if sv.ContainerExtension != "" {
			containerExt = sv.ContainerExtension
		}
		if sv.Quality != "" {
			quality = sv.Quality
		}
		if targetURL == "" {
			targetURL = s.resolveVariantURL("movie", sv.StreamID, containerExt, sv.TargetURL)
		}
	}

	if targetURL == "" && mst != nil && s.cfg != nil && s.cfg.GetPlaybackBaseURL() != "" && s.cfg.XCUser != "" && s.cfg.XCPassword != "" {
		targetURL = xc.BuildMovieURL(s.cfg.GetPlaybackBaseURL(), s.cfg.XCUser, s.cfg.XCPassword, movieID, containerExt)
	}
	if targetURL == "" {
		http.Error(w, "Movie target stream unavailable", http.StatusNotFound)
		return
	}

	var meta *skimmarrMetadata
	if s.cfg != nil && strings.TrimSpace(s.cfg.SkimmarrURL) != "" {
		title := ""
		year := 0
		if mst != nil {
			year = mst.Year
			title = normalizeSkimmarrTitle(mst.Title, year)
		}
		meta = &skimmarrMetadata{
			MediaType: "movie",
			Title:     title,
			Year:      year,
			Quality:   normalizeSkimmarrQuality(quality, effKey),
		}
	}

	finalRedirect := s.format302Target(targetURL, nil, meta)
	log.Printf("[Proxy] Movie %s (ID %d, variant %s) -> 302 %s", ident, movieID, effKey, xc.RedactURL(finalRedirect))

	w.Header().Set("Cache-Control", "no-store, no-cache, must-revalidate")
	http.Redirect(w, r, finalRedirect, http.StatusFound)

	if r.Method != http.MethodHead && s.onPlaybackStarted != nil {
		ev := emby.PlaybackEvent{
			ItemType:     "movie",
			ItemID:       movieID,
			VariantKey:   effKey,
			TargetURL:    targetURL,
			ContainerExt: containerExt,
		}
		if mst != nil {
			ev.TMDBID = mst.TMDBID
			ev.IMDBID = mst.IMDBID
			ev.Title = mst.Title
			ev.FolderName = mst.FolderName
			ev.Shard = mst.Shard
			if mst.FolderName != "" && s.cfg != nil && s.cfg.OutputDir != "" {
				cleanTitle := sanitizer.CleanTitle(mst.Title)
				ev.STRMPath = filepath.Join(models.ItemFolderDir(s.cfg.OutputDir, "movie", mst.Shard, mst.FolderName), movieVariantFilename(cleanTitle, mst.Year, effKey, quality))
			}
		}
		go s.onPlaybackStarted(ev)
	}
}

func (s *Server) handleSeriesPlay(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/play/series/")
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) < 3 {
		http.Error(w, "Invalid series playback path", http.StatusBadRequest)
		return
	}

	ident := parts[0]
	seasonNum, sErr := strconv.Atoi(parts[1])
	episodeNum, eErr := strconv.Atoi(parts[2])
	if sErr != nil || eErr != nil || seasonNum < 0 || episodeNum < 0 {
		http.Error(w, "Invalid season or episode number", http.StatusBadRequest)
		return
	}
	variantKey := "base"
	if len(parts) >= 4 && parts[3] != "" {
		variantKey = parts[3]
	}

	if s.database == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}

	seriesID, _, err := s.database.GetSeriesIDByIdentifier(ident)
	if err != nil || seriesID <= 0 {
		http.Error(w, fmt.Sprintf("Unknown series identifier %q", ident), http.StatusNotFound)
		return
	}

	st, _ := s.database.GetSeriesState(seriesID)
	if st != nil && st.DeletedAt != nil && s.onSeriesRediscovery != nil {
		newID, rErr := s.onSeriesRediscovery(seriesID)
		if rErr != nil {
			log.Printf("[Proxy] Soft-deleted Series ID %d rediscovery failed: %v", seriesID, rErr)
			http.Error(w, "Series unavailable upstream", http.StatusNotFound)
			return
		}
		if newID > 0 {
			seriesID = newID
			st, _ = s.database.GetSeriesState(seriesID)
		}
	}

	if (st == nil || !st.IsActivated) && s.onActivation != nil {
		log.Printf("[Proxy] Unactivated Series %s (ID %d) played at S%02dE%02d. Running VIP on-demand activation...", ident, seriesID, seasonNum, episodeNum)
		if actErr := s.waitForSeriesActivation(seriesID); actErr != nil {
			log.Printf("[Proxy] VIP activation failed for Series ID %d: %v", seriesID, actErr)
			http.Error(w, "Series activation failed upstream", http.StatusBadGateway)
			return
		}
		st, _ = s.database.GetSeriesState(seriesID)
	}

	sv, _ := s.database.GetSeriesEpisodeVariant(seriesID, seasonNum, episodeNum, variantKey)
	effKey := variantKey
	if sv == nil && variantKey != "base" {
		effKey = "base"
		sv, _ = s.database.GetSeriesEpisodeVariant(seriesID, seasonNum, episodeNum, "base")
	}

	var targetURL, containerExt string
	if sv != nil {
		containerExt = sv.ContainerExtension
		targetURL = s.resolveVariantURL("series", sv.StreamID, containerExt, sv.TargetURL)
	}
	if targetURL == "" && sv != nil && strings.Contains(sv.TargetURL, "/proxy/vod/") && s.onActivation != nil {
		log.Printf("[Proxy] Migrated Series %s (ID %d S%02dE%02d) still holds legacy /proxy/vod/ target; refreshing upstream XC episodes now...", ident, seriesID, seasonNum, episodeNum)
		if actErr := s.waitForSeriesActivation(seriesID); actErr != nil {
			log.Printf("[Proxy] Legacy episode refresh failed for Series ID %d: %v", seriesID, actErr)
		} else {
			st, _ = s.database.GetSeriesState(seriesID)
			if refreshedSV, _ := s.database.GetSeriesEpisodeVariant(seriesID, seasonNum, episodeNum, effKey); refreshedSV != nil {
				sv = refreshedSV
				containerExt = sv.ContainerExtension
				targetURL = s.resolveVariantURL("series", sv.StreamID, containerExt, sv.TargetURL)
			}
		}
	}
	if targetURL == "" {
		// Fallback for Season 01 E01 placeholders pointing at shows whose episodes begin in Season 2+
		if firstSV, _ := s.database.GetFirstAvailableSeriesVariant(seriesID, effKey); firstSV != nil {
			resolved := s.resolveVariantURL("series", firstSV.StreamID, firstSV.ContainerExtension, firstSV.TargetURL)
			if resolved == "" && strings.Contains(firstSV.TargetURL, "/proxy/vod/") && s.onActivation != nil {
				if actErr := s.waitForSeriesActivation(seriesID); actErr == nil {
					st, _ = s.database.GetSeriesState(seriesID)
					if refreshedSV, _ := s.database.GetFirstAvailableSeriesVariant(seriesID, effKey); refreshedSV != nil {
						targetURL = s.resolveVariantURL("series", refreshedSV.StreamID, refreshedSV.ContainerExtension, refreshedSV.TargetURL)
					}
				}
			} else if resolved != "" {
				targetURL = resolved
			}
		}
	}
	if targetURL == "" {
		http.Error(w, fmt.Sprintf("Episode S%02dE%02d not found for series %d", seasonNum, episodeNum, seriesID), http.StatusNotFound)
		return
	}

	var nextURLs []string
	var nextEpisodes []string
	if s.cfg != nil && strings.TrimSpace(s.cfg.SkimmarrURL) != "" && s.cfg.PrehydrateCount > 0 {
		if nextEps, nErr := s.database.GetNextSeriesEpisodes(seriesID, seasonNum, episodeNum, effKey, s.cfg.PrehydrateCount); nErr == nil {
			for _, ep := range nextEps {
				if nextTarget := s.resolveVariantURL("series", ep.StreamID, ep.ContainerExtension, ep.TargetURL); nextTarget != "" {
					nextURLs = append(nextURLs, nextTarget)
					nextEpisodes = append(nextEpisodes, fmt.Sprintf("%dx%d", ep.SeasonNum, ep.EpisodeNum))
				}
			}
		}
	}

	var meta *skimmarrMetadata
	if s.cfg != nil && strings.TrimSpace(s.cfg.SkimmarrURL) != "" {
		svQuality := ""
		if sv != nil {
			svQuality = sv.Quality
		}
		title := ""
		year := 0
		seriesHintID := formatSkimmarrSeriesID(seriesID, "", "")
		if st != nil {
			year = st.Year
			title = normalizeSkimmarrTitle(st.Title, year)
			seriesHintID = formatSkimmarrSeriesID(seriesID, st.TMDBID, st.IMDBID)
		}
		meta = &skimmarrMetadata{
			MediaType:    "series",
			Title:        title,
			Year:         year,
			Season:       seasonNum,
			Episode:      episodeNum,
			SeriesID:     seriesHintID,
			Quality:      normalizeSkimmarrQuality(svQuality, effKey),
			NextEpisodes: nextEpisodes,
		}
	}

	finalRedirect := s.format302Target(targetURL, nextURLs, meta)
	log.Printf("[Proxy] Series %s (ID %d S%02dE%02d, next=%d) -> 302 %s", ident, seriesID, seasonNum, episodeNum, len(nextURLs), xc.RedactURL(finalRedirect))

	w.Header().Set("Cache-Control", "no-store, no-cache, must-revalidate")
	http.Redirect(w, r, finalRedirect, http.StatusFound)

	if r.Method != http.MethodHead && s.onPlaybackStarted != nil {
		ev := emby.PlaybackEvent{
			ItemType:     "series",
			ItemID:       seriesID,
			Season:       seasonNum,
			Episode:      episodeNum,
			VariantKey:   effKey,
			TargetURL:    targetURL,
			ContainerExt: containerExt,
		}
		if st != nil {
			ev.TMDBID = st.TMDBID
			ev.IMDBID = st.IMDBID
			ev.Title = st.Title
			ev.FolderName = st.FolderName
			ev.Shard = st.Shard
			if st.FolderName != "" && s.cfg != nil && s.cfg.OutputDir != "" {
				cleanTitle := sanitizer.CleanTitle(st.Title)
				safeShow := sanitizer.SanitizeFileName(cleanTitle)
				ev.STRMPath = filepath.Join(
					models.ItemFolderDir(s.cfg.OutputDir, "series", st.Shard, st.FolderName),
					fmt.Sprintf("Season %02d", seasonNum),
					fmt.Sprintf("%s - S%02dE%02d.strm", safeShow, seasonNum, episodeNum),
				)
			}
		}
		go s.onPlaybackStarted(ev)
	}
}

func movieVariantFilename(title string, year int, variantKey, quality string) string {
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
