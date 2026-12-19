package xc

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestClientCategoriesMoviesAndSeries(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/player_api.php" {
			http.NotFound(w, r)
			return
		}
		q := r.URL.Query()
		if q.Get("username") != "alice" || q.Get("password") != "secret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		switch q.Get("action") {
		case "get_vod_categories":
			_, _ = w.Write([]byte(`[
				{"category_id": "10", "category_name": "4K Movies", "parent_id": 0},
				{"category_id": 11, "category_name": "18+ Adult", "parent_id": 0}
			]`))
		case "get_series_categories":
			_, _ = w.Write([]byte(`[
				{"category_id": "20", "category_name": "Drama", "parent_id": 0}
			]`))
		case "get_vod_streams":
			_, _ = w.Write([]byte(`[
				{
					"stream_id": 1001,
					"name": "The Thing (1982) [EN]",
					"year": 1982,
					"tmdb_id": "1091",
					"imdb_id": "tt0084787",
					"rating": 8.2,
					"added": "1710000000",
					"is_adult": 0,
					"category_id": "10",
					"container_extension": "mkv"
				},
				{
					"stream_id": "1002",
					"name": "Hidden Gem",
					"release_date": "2023-05-12",
					"tmdb": 555666,
					"rating": "7.5",
					"added": 1710000100,
					"is_adult": "1",
					"category_ids": [11],
					"container_extension": ".mp4"
				}
			]`))
		case "get_series":
			_, _ = w.Write([]byte(`[
				{
					"series_id": "2001",
					"name": "Breaking Bad [EN]",
					"year": "",
					"releaseDate": "2008-01-20",
					"last_modified": "1796189293",
					"rating": 9.5,
					"tmdb": "1396",
					"imdb_id": "tt0903747",
					"category_id": 20
				}
			]`))
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer ts.Close()

	c := NewClient(ts.URL, "alice", "secret", true)
	ctx := context.Background()

	vodCats, err := c.GetVodCategories(ctx)
	if err != nil || len(vodCats) != 2 {
		t.Fatalf("GetVodCategories = %+v, err=%v", vodCats, err)
	}
	if vodCats[0].ID != "10" || vodCats[0].CategoryType != "movie" {
		t.Errorf("unexpected vodCat[0]: %+v", vodCats[0])
	}

	srsCats, err := c.GetSeriesCategories(ctx)
	if err != nil || len(srsCats) != 1 || srsCats[0].CategoryType != "series" {
		t.Fatalf("GetSeriesCategories = %+v, err=%v", srsCats, err)
	}

	movies, err := c.GetVodStreams(ctx, "")
	if err != nil || len(movies) != 2 {
		t.Fatalf("GetVodStreams = %+v, err=%v", movies, err)
	}
	m1 := movies[0]
	if m1.StreamID != 1001 || m1.Name != "The Thing (1982)" || m1.Year != 1982 || m1.TMDBID != "1091" || m1.ContainerExtension != "mkv" || m1.IsAdult {
		t.Errorf("unexpected movie[0]: %+v", m1)
	}
	m2 := movies[1]
	if m2.StreamID != 1002 || m2.Year != 2023 || m2.TMDBID != "555666" || m2.CategoryID != "11" || m2.ContainerExtension != "mp4" || !m2.IsAdult {
		t.Errorf("unexpected movie[1]: %+v", m2)
	}

	series, err := c.GetSeries(ctx, "")
	if err != nil || len(series) != 1 {
		t.Fatalf("GetSeries = %+v, err=%v", series, err)
	}
	s1 := series[0]
	if s1.SeriesID != 2001 || s1.Name != "Breaking Bad" || s1.Year != 2008 || s1.LastModified != 1796189293 || s1.TMDBID != "1396" || s1.CategoryID != "20" {
		t.Errorf("unexpected series[0]: %+v", s1)
	}
}

func TestGetSeriesInfoPolymorphicShapes(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sid := r.URL.Query().Get("series_id")
		switch sid {
		case "1":
			// Standard Dispatcharr map + info object
			_, _ = w.Write([]byte(`{
				"info": {"name": "The Show [EN]", "tmdb": "1234", "releaseDate": "2020-01-01"},
				"episodes": {
					"0": [{"id": "900", "episode_num": "1", "title": "Special", "container_extension": "mkv"}],
					"1": [{"id": 901, "season": 1, "episode_num": 1, "title": "Pilot", "container_extension": "mp4"}],
					"2": [{"id": 902, "episode_num": 1, "title": "S2 Ep1"}]
				}
			}`))
		case "2":
			// Quirky raw provider: info as 1-element list + empty [] episodes
			_, _ = w.Write([]byte(`{
				"info": [{"name": "Empty Show", "year": "2024"}],
				"episodes": []
			}`))
		case "3":
			// Flat episode array
			_, _ = w.Write([]byte(`{
				"info": null,
				"episodes": [
					{"id": 301, "season": "2", "episode_num": "3", "title": "Flat Ep", "container_extension": "ts"}
				]
			}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	c := NewClient(ts.URL, "u", "p", true)
	ctx := context.Background()

	// 1. Map with Season 0 preserved & sorted
	info1, err := c.GetSeriesInfo(ctx, 1)
	if err != nil {
		t.Fatalf("GetSeriesInfo(1) error: %v", err)
	}
	if info1.Series.Name != "The Show" || info1.Series.TMDBID != "1234" || info1.Series.Year != 2020 {
		t.Errorf("unexpected info1.Series: %+v", info1.Series)
	}
	if len(info1.Episodes) != 3 {
		t.Fatalf("expected 3 episodes, got %d", len(info1.Episodes))
	}
	if info1.Episodes[0].SeasonNumber != 0 || info1.Episodes[0].ID != 900 {
		t.Errorf("expected Season 0 first, got %+v", info1.Episodes[0])
	}
	if info1.Episodes[1].SeasonNumber != 1 || info1.Episodes[1].ContainerExtension != "mp4" {
		t.Errorf("unexpected ep1: %+v", info1.Episodes[1])
	}
	if info1.Episodes[2].SeasonNumber != 2 || info1.Episodes[2].ContainerExtension != "mkv" {
		t.Errorf("unexpected ep2 (default mkv): %+v", info1.Episodes[2])
	}

	// 2. Empty array episodes & list info
	info2, err := c.GetSeriesInfo(ctx, 2)
	if err != nil {
		t.Fatalf("GetSeriesInfo(2) error: %v", err)
	}
	if info2.Series.Name != "Empty Show" || info2.Series.Year != 2024 || len(info2.Episodes) != 0 {
		t.Errorf("unexpected info2: %+v", info2)
	}

	// 3. Flat array episodes
	info3, err := c.GetSeriesInfo(ctx, 3)
	if err != nil || len(info3.Episodes) != 1 || info3.Episodes[0].SeasonNumber != 2 || info3.Episodes[0].EpisodeNumber != 3 {
		t.Fatalf("unexpected info3: %+v, err=%v", info3, err)
	}
}

func TestErrorsProbeAndCredentialRedaction(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/player_api.php":
			w.WriteHeader(http.StatusTooManyRequests)
		case "/movie/alice/supersecret/123.mkv":
			if r.Header.Get("Range") != "bytes=0-0" {
				t.Errorf("expected Range: bytes=0-0 probe header, got %q", r.Header.Get("Range"))
			}
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("x"))
		default:
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
	defer ts.Close()

	c := NewClient(ts.URL, "alice", "supersecret", true)
	if _, err := c.GetVodStreams(context.Background(), ""); !errors.Is(err, ErrRateLimited) {
		t.Errorf("expected ErrRateLimited, got %v", err)
	}

	movieURL := BuildMovieURL(ts.URL, "alice", "supersecret", 123, "mkv")
	code, err := c.ProbeStreamURL(context.Background(), movieURL)
	if err != nil || code != http.StatusPartialContent {
		t.Fatalf("ProbeStreamURL = %d, err=%v", code, err)
	}

	// Verify RedactURL scrubs direct XC, API URLs, and nested Skimmarr URLs
	samples := []string{
		"https://dp.example.com/movie/alice/supersecret/123.mkv",
		"https://dp.example.com/series/alice/supersecret/456.mp4",
		"https://dp.example.com/player_api.php?username=alice&password=supersecret&action=get_series",
		"http://skimmarr:8080/stream?url=http%3A%2F%2Fprov.example.com%2Fseries%2Falice%2Fsupersecret%2F456.mkv&user=alice&next_url=http%3A%2F%2Fprov.example.com%2Fseries%2Falice%2Fsupersecret%2F457.mkv",
		"http://skimmarr:8080/stream?url=http%3A%2F%2Fprov.example.com%2Fseries%2Falice%2Fsupersecret%2F456.mkv&user=alice&next_url=http%3A%2F%2Fprov.example.com%2Fseries%2Falice%2Fsupersecret%2F457.mkv&media_type=series&title=Breaking+Bad&year=2008&season=1&episode=1&series_id=tmdb%3A1396&quality=base&next_ep=1x2",
	}
	for _, s := range samples {
		redacted := RedactURL(s)
		if strings.Contains(redacted, "supersecret") || strings.Contains(redacted, "alice") {
			t.Errorf("RedactURL leaked credentials! input=%q output=%q", s, redacted)
		}
	}
	redactedMeta := RedactURL(samples[4])
	if !strings.Contains(redactedMeta, "media_type=series") || !strings.Contains(redactedMeta, "next_ep=1x2") {
		t.Errorf("RedactURL dropped non-credential metadata hints: %q", redactedMeta)
	}
}

func Test2DEpisodesFlexIntSliceRetriesAndSanitizedBuildError(t *testing.T) {
	// 1. 2D episode array (PHP 0-indexed nested slices)
	var attempts atomic.Int32
	var rateLimitAttempts atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		switch q.Get("action") {
		case "get_series_info":
			_, _ = w.Write([]byte(`{
				"info": {"name": "Nested Show"},
				"episodes": [
					[{"id": 500, "episode_num": 1, "title": "Special Ep"}],
					[{"id": 501, "episode_num": 1, "title": "S1 Ep1"}, {"id": 502, "season": 1, "episode_num": 2, "title": "S1 Ep2"}]
				]
			}`))
		case "get_vod_streams":
			if q.Get("category_id") == "retry" {
				if attempts.Add(1) == 1 {
					w.WriteHeader(http.StatusBadGateway)
					return
				}
				_, _ = w.Write([]byte(`[
					{"stream_id": 1, "name": "Single Int", "category_ids": 10},
					{"stream_id": 2, "name": "Single Str", "category_ids": "20"},
					{"stream_id": 3, "name": "Empty Str", "category_ids": ""},
					{"stream_id": 4, "name": "Null Val", "category_ids": null},
					{"stream_id": 5, "name": "Str Slice", "category_ids": ["30"]},
					{"stream_id": 6, "name": "Int Slice", "category_ids": [40, 41]}
				]`))
				return
			}
			rateLimitAttempts.Add(1)
			w.WriteHeader(http.StatusTooManyRequests)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer ts.Close()

	c := NewClient(ts.URL, "alice", "supersecret", true)
	ctx := context.Background()

	info, err := c.GetSeriesInfo(ctx, 42)
	if err != nil {
		t.Fatalf("GetSeriesInfo(2D) error: %v", err)
	}
	if len(info.Episodes) != 3 {
		t.Fatalf("expected 3 episodes from 2D array, got %d: %+v", len(info.Episodes), info.Episodes)
	}
	if info.Episodes[0].SeasonNumber != 0 || info.Episodes[0].ID != 500 {
		t.Errorf("expected outer index 0 fallbackSeason for ep 500, got %+v", info.Episodes[0])
	}
	if info.Episodes[1].SeasonNumber != 1 || info.Episodes[2].SeasonNumber != 1 {
		t.Errorf("expected outer index 1 / explicit season 1, got %+v", info.Episodes[1:])
	}

	// 2. Transient 502 retries once + FlexIntSlice polymorphic shapes
	movies, err := c.GetVodStreams(ctx, "retry")
	if err != nil {
		t.Fatalf("GetVodStreams(retry) error: %v", err)
	}
	if attempts.Load() != 2 {
		t.Errorf("expected 2 attempts on transient 502, got %d", attempts.Load())
	}
	wantCats := []string{"10", "20", "retry", "retry", "30", "40"}
	if len(movies) != len(wantCats) {
		t.Fatalf("expected %d movies, got %d", len(wantCats), len(movies))
	}
	for i, want := range wantCats {
		if movies[i].CategoryID != want {
			t.Errorf("movie[%d] CategoryID = %q, want %q", i, movies[i].CategoryID, want)
		}
	}

	// 3. HTTP 429 fails immediately with 0 retries
	if _, err := c.GetVodStreams(ctx, "limit"); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("expected ErrRateLimited, got %v", err)
	}
	if rateLimitAttempts.Load() != 1 {
		t.Errorf("expected 0 retries on 429 (1 attempt), got %d", rateLimitAttempts.Load())
	}

	// 4. Fallback RedactURL handles user=, password=, and URL-encoded /movie/ paths
	rawErr := `parse "http://host:8080/stream?url=http%3A%2F%2Fprov%2Fmovie%2Falice%2Fsupersecret%2F99.mkv&user=alice&password=supersecret": invalid character`
	redactedErr := RedactURL(rawErr)
	if strings.Contains(redactedErr, "alice") || strings.Contains(redactedErr, "supersecret") {
		t.Errorf("fallback RedactURL leaked credentials: %q", redactedErr)
	}

	// 5. Invalid baseURL request-build error does not leak credentials
	badClient := NewClient("http://bad\x7fhost", "alice", "supersecret", false)
	_, err = badClient.GetVodStreams(ctx, "")
	if err == nil {
		t.Fatalf("expected error for invalid baseURL")
	}
	if strings.Contains(err.Error(), "alice") || strings.Contains(err.Error(), "supersecret") {
		t.Errorf("request-build error leaked credentials: %v", err)
	}
}
