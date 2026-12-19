package strm

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"dp2strm/pkg/models"
)

func TestFormatIdentifiers(t *testing.T) {
	// Movie tests
	if got := FormatMovieIdentifier("1739639", "tt36615831", 1198086); got != "tmdb:1739639" {
		t.Errorf("FormatMovieIdentifier with TMDB got %q; want %q", got, "tmdb:1739639")
	}
	if got := FormatMovieIdentifier("", "tt36615831", 1198086); got != "imdb:tt36615831" {
		t.Errorf("FormatMovieIdentifier with IMDb got %q; want %q", got, "imdb:tt36615831")
	}
	if got := FormatMovieIdentifier("", "", 1198086); got != "1198086" {
		t.Errorf("FormatMovieIdentifier fallback got %q; want %q", got, "1198086")
	}

	// Series tests
	if got := FormatSeriesIdentifier("218510", "tt12345", 26078); got != "tmdb:218510" {
		t.Errorf("FormatSeriesIdentifier with TMDB got %q; want %q", got, "tmdb:218510")
	}
	if got := FormatSeriesIdentifier("", "tt12345", 26078); got != "imdb:tt12345" {
		t.Errorf("FormatSeriesIdentifier with IMDb got %q; want %q", got, "imdb:tt12345")
	}
	if got := FormatSeriesIdentifier("", "", 26078); got != "26078" {
		t.Errorf("FormatSeriesIdentifier fallback got %q; want %q", got, "26078")
	}
}

func TestGenerateSeriesProxyURL(t *testing.T) {
	cfg := &models.Config{
		URL: "http://localhost:8080",
	}

	url := GenerateSeriesProxyURL(cfg, "tmdb:218510", 1, 1, "base")
	want := "http://localhost:8080/play/series/tmdb:218510/1/1"
	if url != want {
		t.Errorf("GenerateSeriesProxyURL got %q; want %q", url, want)
	}

	urlNumeric := GenerateSeriesProxyURL(cfg, "30998", 1, 1, "base")
	wantNumeric := "http://localhost:8080/play/series/30998/1/1"
	if urlNumeric != wantNumeric {
		t.Errorf("GenerateSeriesProxyURL numeric got %q; want %q", urlNumeric, wantNumeric)
	}
}

func TestGenerateMovieProxyURL(t *testing.T) {
	cfg := &models.Config{
		URL:  "http://dp2strm:9199",
		Port: 9199,
	}

	// Base version with TMDB
	baseURL := GenerateMovieProxyURL(cfg, "tmdb:1739639", "base")
	wantBase := "http://dp2strm:9199/play/movie/tmdb:1739639"
	if baseURL != wantBase {
		t.Errorf("GenerateMovieProxyURL base got %q; want %q", baseURL, wantBase)
	}

	// 4K variant version with TMDB
	fourKURL := GenerateMovieProxyURL(cfg, "tmdb:1739639", "4k")
	wantFourK := "http://dp2strm:9199/play/movie/tmdb:1739639/4k"
	if fourKURL != wantFourK {
		t.Errorf("GenerateMovieProxyURL 4k got %q; want %q", fourKURL, wantFourK)
	}

	// Numeric fallback
	numURL := GenerateMovieProxyURL(cfg, "1086665", "base")
	wantNum := "http://dp2strm:9199/play/movie/1086665"
	if numURL != wantNum {
		t.Errorf("GenerateMovieProxyURL numeric got %q; want %q", numURL, wantNum)
	}

	// Explicit URL is honored verbatim (never auto-appending container Port)
	cases := []struct {
		url  string
		port int
		want string
	}{
		{"http://dp2strm", 9199, "http://dp2strm/play/movie/tmdb:1739639/4k"},
		{"https://fencerr.example.com", 8080, "https://fencerr.example.com/play/movie/tmdb:1739639/4k"},
		{"http://fencerr.home.arpa/", 8080, "http://fencerr.home.arpa/play/movie/tmdb:1739639/4k"},
		{"http://192.168.1.50:9199", 8080, "http://192.168.1.50:9199/play/movie/tmdb:1739639/4k"},
		{"https://media.example.com/fencerr/", 8080, "https://media.example.com/fencerr/play/movie/tmdb:1739639/4k"},
		{"", 9199, "http://localhost:9199/play/movie/tmdb:1739639/4k"},
	}
	for _, tc := range cases {
		cfgCase := &models.Config{URL: tc.url, Port: tc.port}
		if got := GenerateMovieProxyURL(cfgCase, "tmdb:1739639", "4k"); got != tc.want {
			t.Errorf("GenerateMovieProxyURL(url=%q, port=%d) = %q; want %q", tc.url, tc.port, got, tc.want)
		}
	}
}

func TestWriteSTRMFileDetailedAndMtimePreservation(t *testing.T) {
	tempDir := t.TempDir()
	strmPath := filepath.Join(tempDir, "test.strm")
	content := "http://localhost:8080/play/movie/123.mkv"

	// 1. Initial write -> STRMCreated
	status, err := WriteSTRMFileDetailed(strmPath, content)
	if err != nil {
		t.Fatalf("WriteSTRMFileDetailed failed: %v", err)
	}
	if status != STRMCreated {
		t.Errorf("expected status = STRMCreated for initial write, got %v", status)
	}

	// Set mtime to 1 hour ago
	pastTime := time.Now().Add(-1 * time.Hour).Truncate(time.Second)
	if err := os.Chtimes(strmPath, pastTime, pastTime); err != nil {
		t.Fatalf("failed to set past mtime: %v", err)
	}

	// 2. Second write with IDENTICAL content -> STRMPreserved
	statusSecond, err := WriteSTRMFileDetailed(strmPath, content)
	if err != nil {
		t.Fatalf("WriteSTRMFileDetailed second call failed: %v", err)
	}
	if statusSecond != STRMPreserved {
		t.Errorf("expected status = STRMPreserved when content is unchanged, got %v", statusSecond)
	}

	// Verify mtime was preserved
	info, err := os.Stat(strmPath)
	if err != nil {
		t.Fatalf("failed to stat file: %v", err)
	}
	if info.ModTime().Unix() != pastTime.Unix() {
		t.Errorf("mtime changed! got %v; want %v", info.ModTime(), pastTime)
	}

	// 3. Third write with UPDATED content (in-place URL rewrite) -> STRMUpdated
	newContent := "http://localhost:8080/play/movie/tmdb:123.mkv"
	statusThird, err := WriteSTRMFileDetailed(strmPath, newContent)
	if err != nil {
		t.Fatalf("WriteSTRMFileDetailed third call failed: %v", err)
	}
	if statusThird != STRMUpdated {
		t.Errorf("expected status = STRMUpdated for in-place URL rewrite, got %v", statusThird)
	}

	// Verify mtime was still preserved after in-place URL update!
	infoUpdated, err := os.Stat(strmPath)
	if err != nil {
		t.Fatalf("failed to stat file: %v", err)
	}
	if infoUpdated.ModTime().Unix() != pastTime.Unix() {
		t.Errorf("mtime changed after in-place URL update! got %v; want %v", infoUpdated.ModTime(), pastTime)
	}
}

func TestRewriteSTRMBaseURLAndMismatchHelpers(t *testing.T) {
	// 1. NeedsBaseURLRewrite
	if got, needed := NeedsBaseURLRewrite("http://old:8080/play/movie/tmdb:123/4k", "http://new:9199/"); !needed || got != "http://new:9199/play/movie/tmdb:123/4k" {
		t.Fatalf("movie 4k rewrite = (%q, %v); want (http://new:9199/play/movie/tmdb:123/4k, true)", got, needed)
	}
	if got, needed := NeedsBaseURLRewrite("http://old:8080/play/series/tmdb:456/1/2\n", "http://new:9199"); !needed || got != "http://new:9199/play/series/tmdb:456/1/2" {
		t.Fatalf("series ep rewrite = (%q, %v); want (http://new:9199/play/series/tmdb:456/1/2, true)", got, needed)
	}
	if _, needed := NeedsBaseURLRewrite("http://new:9199/play/movie/tmdb:123", "http://new:9199"); needed {
		t.Fatalf("expected identical base URL to skip rewrite")
	}
	if _, needed := NeedsBaseURLRewrite("http://external.example/video.mkv", "http://new:9199"); needed {
		t.Fatalf("expected non-/play/ URL untouched")
	}

	// 2. IsOnlyBaseURLMismatch
	if !IsOnlyBaseURLMismatch("http://old:8080/play/movie/tmdb:123", "http://new:9199/play/movie/tmdb:123") {
		t.Fatalf("expected true when only base URL differs")
	}
	if IsOnlyBaseURLMismatch("http://old:8080/play/movie/123", "http://new:9199/play/movie/tmdb:123") {
		t.Fatalf("expected false when identifier suffix also differs")
	}
	if IsOnlyBaseURLMismatch("http://new:9199/play/movie/tmdb:123", "http://new:9199/play/movie/tmdb:123") {
		t.Fatalf("expected false when URLs match identically")
	}

	// 3. RewriteSTRMBaseURL preserves mtime & skips unchanged/non-play files
	tempDir := t.TempDir()
	past := time.Now().Add(-2 * time.Hour).Truncate(time.Second)

	mvPath := filepath.Join(tempDir, "movie.strm")
	if err := os.WriteFile(mvPath, []byte("http://old:8080/play/movie/tmdb:123/4k"), 0666); err != nil {
		t.Fatal(err)
	}
	_ = os.Chtimes(mvPath, past, past)

	status, err := RewriteSTRMBaseURL(mvPath, "http://new:9199")
	if err != nil || status != STRMUpdated {
		t.Fatalf("RewriteSTRMBaseURL movie = (%v, %v); want (STRMUpdated, nil)", status, err)
	}
	gotBytes, _ := os.ReadFile(mvPath)
	if string(gotBytes) != "http://new:9199/play/movie/tmdb:123/4k" {
		t.Fatalf("rewritten content = %q", string(gotBytes))
	}
	info, _ := os.Stat(mvPath)
	if info.ModTime().Unix() != past.Unix() {
		t.Fatalf("expected mtime preserved: got %v want %v", info.ModTime(), past)
	}

	// Second call is STRMPreserved
	status2, err := RewriteSTRMBaseURL(mvPath, "http://new:9199")
	if err != nil || status2 != STRMPreserved {
		t.Fatalf("second RewriteSTRMBaseURL = (%v, %v); want (STRMPreserved, nil)", status2, err)
	}

	// Non-/play/ file preserved untouched
	extPath := filepath.Join(tempDir, "external.strm")
	_ = os.WriteFile(extPath, []byte("http://cdn.example/stream.m3u8"), 0666)
	status3, err := RewriteSTRMBaseURL(extPath, "http://new:9199")
	if err != nil || status3 != STRMPreserved {
		t.Fatalf("external RewriteSTRMBaseURL = (%v, %v); want (STRMPreserved, nil)", status3, err)
	}
}
