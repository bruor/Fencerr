package nfo

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestActivationEpisodeNFOContentAndMtimePreservation(t *testing.T) {
	tempDir := t.TempDir()
	actNFOPath := filepath.Join(tempDir, "Rebus (2024) - S01E01.nfo")

	updated, err := WriteActivationEpisodeNFO(actNFOPath, "Rebus (2024)")
	if err != nil {
		t.Fatalf("WriteActivationEpisodeNFO failed: %v", err)
	}
	if !updated {
		t.Errorf("expected updated = true for initial activation NFO write")
	}

	contentBytes, err := os.ReadFile(actNFOPath)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	content := string(contentBytes)

	expectedTags := []string{
		"<title>" + ActivationPlaceholderTitle + "</title>",
		"<season>1</season>",
		"<episode>1</episode>",
		"<watched>false</watched>",
		"<playcount>0</playcount>",
		"<runtime>1</runtime>",
		"Press Play to start watching &#39;Rebus (2024)&#39;",
	}
	for _, tag := range expectedTags {
		if !strings.Contains(content, tag) {
			t.Errorf("Expected activation NFO to contain %q, got:\n%s", tag, content)
		}
	}

	// Preserve mtime on identical rewrite
	pastTime := time.Now().Add(-2 * time.Hour).Truncate(time.Second)
	if err := os.Chtimes(actNFOPath, pastTime, pastTime); err != nil {
		t.Fatalf("failed to set past mtime: %v", err)
	}
	updatedSecond, err := WriteActivationEpisodeNFO(actNFOPath, "Rebus (2024)")
	if err != nil {
		t.Fatalf("second WriteActivationEpisodeNFO failed: %v", err)
	}
	if updatedSecond {
		t.Errorf("expected updated = false for identical content")
	}
	info, _ := os.Stat(actNFOPath)
	if info.ModTime().Unix() != pastTime.Unix() {
		t.Errorf("mtime changed for identical placeholder NFO: got %v want %v", info.ModTime(), pastTime)
	}
}

func TestIsActivationPlaceholderTitle(t *testing.T) {
	positives := []string{
		ActivationPlaceholderTitle,
		"⚡ Play to Activate Series",
		"Play Episode 1 to Load All Seasons",
		"play to activate",
	}
	for _, p := range positives {
		if !IsActivationPlaceholderTitle(p) {
			t.Errorf("IsActivationPlaceholderTitle(%q) = false; want true", p)
		}
	}

	negatives := []string{
		"",
		"Pilot",
		"Episode 1",
		"The Beginning",
		"Activated",
		"Reactivate",
	}
	for _, n := range negatives {
		if IsActivationPlaceholderTitle(n) {
			t.Errorf("IsActivationPlaceholderTitle(%q) = true; want false", n)
		}
	}
}

func TestIsActivationPlaceholderOverview(t *testing.T) {
	positives := []string{
		"Press Play to start watching 'Only Murders in the Building (2021)'. Episode 1 will begin right away, and all remaining seasons and episodes will automatically appear in your library within moments.",
		"  PRESS PLAY TO START WATCHING 'Show'. ALL REMAINING SEASONS WILL AUTOMATICALLY APPEAR IN YOUR LIBRARY. ",
	}
	for _, p := range positives {
		if !IsActivationPlaceholderOverview(p) {
			t.Errorf("IsActivationPlaceholderOverview(%q) = false; want true", p)
		}
	}

	negatives := []string{
		"",
		"Three strangers share an obsession with true crime.",
		"Press play to start watching this movie.",
		"New episodes automatically appear in your library.",
	}
	for _, n := range negatives {
		if IsActivationPlaceholderOverview(n) {
			t.Errorf("IsActivationPlaceholderOverview(%q) = true; want false", n)
		}
	}
}
