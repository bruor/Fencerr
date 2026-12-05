package models

import (
	"path/filepath"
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
