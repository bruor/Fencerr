package models

import (
	"path/filepath"
	"reflect"
	"testing"
)

func TestConfigHelpers(t *testing.T) {
	cfg := &Config{
		XCURL:         "http://dispatcharr:9191/",
		XCPlaybackURL: "",
		OutputDir:     "/tmp/strm",
		AdultContent:  "disabled",
	}

	if !cfg.IsAdultContentDisabled() {
		t.Errorf("Expected IsAdultContentDisabled() = true for 'disabled'")
	}
	cfg.AdultContent = "enabled"
	if cfg.IsAdultContentDisabled() {
		t.Errorf("Expected IsAdultContentDisabled() = false for 'enabled'")
	}

	if got := cfg.GetPlaybackBaseURL(); got != "http://dispatcharr:9191" {
		t.Errorf("GetPlaybackBaseURL() fallback = %q; want %q", got, "http://dispatcharr:9191")
	}

	cfg.XCPlaybackURL = "https://xc-public.example.com/"
	if got := cfg.GetPlaybackBaseURL(); got != "https://xc-public.example.com" {
		t.Errorf("GetPlaybackBaseURL() override = %q; want %q", got, "https://xc-public.example.com")
	}

	if got := cfg.ResolveDBPath(); got != filepath.Join("/tmp/strm", "fencerr.db") && got != "/data/db/fencerr.db" {
		t.Errorf("Unexpected ResolveDBPath() = %q", got)
	}

	cfg.DBPath = "/custom/path/fencerr.db"
	if got := cfg.ResolveDBPath(); got != "/custom/path/fencerr.db" {
		t.Errorf("ResolveDBPath() with explicit DBPath = %q; want %q", got, "/custom/path/fencerr.db")
	}
}

func TestOrderParsingAndEffectiveAutoActivateOrder(t *testing.T) {
	tokens, disabled, invalid := ParseOrderTokens(" YEAR , rating , year , recent ", false)
	if disabled || len(invalid) != 0 || !reflect.DeepEqual(tokens, []string{"year", "rating", "recent"}) {
		t.Fatalf("unexpected ParseOrderTokens result: tokens=%v disabled=%v invalid=%v", tokens, disabled, invalid)
	}

	tokens, disabled, invalid = ParseOrderTokens("recent,bogus,alphabetical,year", false)
	if disabled || !reflect.DeepEqual(tokens, []string{"recent", "year"}) || !reflect.DeepEqual(invalid, []string{"bogus", "alphabetical"}) {
		t.Fatalf("expected alphabetical rejected when allowAlphabetical=false: tokens=%v disabled=%v invalid=%v", tokens, disabled, invalid)
	}

	tokens, disabled, invalid = ParseOrderTokens("alphabetical,year", true)
	if disabled || len(invalid) != 0 || !reflect.DeepEqual(tokens, []string{"alphabetical", "year"}) {
		t.Fatalf("expected alphabetical allowed when allowAlphabetical=true: tokens=%v disabled=%v invalid=%v", tokens, disabled, invalid)
	}

	for _, raw := range []string{"", "   ", "none", "provider", "recent,provider"} {
		tokens, disabled, _ = ParseOrderTokens(raw, true)
		if !disabled || len(tokens) != 0 {
			t.Errorf("expected %q to explicitly disable ordering, got tokens=%v disabled=%v", raw, tokens, disabled)
		}
	}

	if norm, _ := NormalizeIngestOrder("provider"); norm != "" {
		t.Errorf("NormalizeIngestOrder(provider) = %q; want empty", norm)
	}
	if norm, _ := NormalizeAutoActivateOrder(""); norm != "" {
		t.Errorf("NormalizeAutoActivateOrder('') = %q; want empty", norm)
	}
	if norm, _ := NormalizeAutoActivateOrder("none"); norm != "provider" {
		t.Errorf("NormalizeAutoActivateOrder('none') = %q; want 'provider'", norm)
	}

	cfg := &Config{IngestOrder: "year,rating"}
	if got := cfg.EffectiveAutoActivateOrder(); got != "year,rating" {
		t.Errorf("EffectiveAutoActivateOrder() inherit = %q; want 'year,rating'", got)
	}
	cfg.AutoActivateOrder = "alphabetical"
	if got := cfg.EffectiveAutoActivateOrder(); got != "alphabetical" {
		t.Errorf("EffectiveAutoActivateOrder() override = %q; want 'alphabetical'", got)
	}
}

func TestComputeSortKeyPermutationsAndRatings(t *testing.T) {
	if got := ComputeSortKey(nil, 1700000000, 2026, "9.5"); got != 0 {
		t.Fatalf("expected 0 sort key for empty order, got %d", got)
	}

	recentFirst := ParseIngestOrder("recent,year,rating")
	kNew := ComputeSortKey(recentFirst, 1700000200, 2020, "7.0")
	kTieYearHigh := ComputeSortKey(recentFirst, 1700000100, 2025, "6.0")
	kTieYearSameRatingHigh := ComputeSortKey(recentFirst, 1700000100, 2024, "9.1/10")
	kTieYearSameRatingLow := ComputeSortKey(recentFirst, 1700000100, 2024, "8.2")

	if !(kNew > kTieYearHigh && kTieYearHigh > kTieYearSameRatingHigh && kTieYearSameRatingHigh > kTieYearSameRatingLow && kTieYearSameRatingLow > 0) {
		t.Fatalf("unexpected recent,year,rating ordering: %d > %d > %d > %d",
			kNew, kTieYearHigh, kTieYearSameRatingHigh, kTieYearSameRatingLow)
	}

	yearFirst := ParseIngestOrder("year,recent,rating")
	if ComputeSortKey(yearFirst, 1700000001, 2026, "5.0") <= ComputeSortKey(yearFirst, 1700009999, 2025, "9.9") {
		t.Errorf("expected year,recent,rating to rank 2026 ahead of 2025 regardless of timestamp/rating")
	}

	ratingOnly := ParseIngestOrder("rating")
	if ComputeSortKey(ratingOnly, 0, 0, "85") != ComputeSortKey(ratingOnly, 0, 0, "8.5/10") {
		t.Errorf("expected 100-scale '85' to match '8.5/10'")
	}
	if ComputeSortKey(ratingOnly, 0, 0, "N/A") != 0 || ComputeSortKey(ratingOnly, 0, 0, "-3") != 0 {
		t.Errorf("expected invalid/negative ratings to map to 0")
	}
}
