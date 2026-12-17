package nfo

import (
	"encoding/xml"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"dp2strm/pkg/models"
)

// ActivationPlaceholderTitle is the user-friendly S01E01 title displayed in Emby
// before all seasons and episodes for a series have been loaded.
const ActivationPlaceholderTitle = "▶ Play Episode 1 to Load Full Series"

// EpisodeNFO represents the minimal Kodi/Emby episode NFO used solely for the
// temporary unactivated Season 01 Episode 01 placeholder.
type EpisodeNFO struct {
	XMLName   xml.Name `xml:"episodedetails"`
	Title     string   `xml:"title"`
	Season    int      `xml:"season"`
	Episode   int      `xml:"episode"`
	Plot      string   `xml:"plot,omitempty"`
	Watched   bool     `xml:"watched"`
	PlayCount int      `xml:"playcount"`
	Runtime   int      `xml:"runtime,omitempty"`
}

// IsActivationPlaceholderTitle reports whether an Emby episode title is a Fencerr
// placeholder title (covering both v2 user-friendly copy and legacy v1 wording).
func IsActivationPlaceholderTitle(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	if lower == "" {
		return false
	}
	return strings.Contains(lower, "load full series") ||
		strings.Contains(lower, "load all seasons") ||
		strings.Contains(lower, "play episode 1 to load") ||
		strings.Contains(lower, "play to activate") ||
		strings.Contains(lower, "activate series")
}

// IsActivationPlaceholderOverview reports whether an Emby episode overview matches Fencerr's
// temporary S01E01 activation NFO plot copy.
func IsActivationPlaceholderOverview(overview string) bool {
	lower := strings.ToLower(strings.TrimSpace(overview))
	if lower == "" {
		return false
	}
	return strings.Contains(lower, "press play to start watching") &&
		strings.Contains(lower, "automatically appear in your library")
}

// WriteActivationEpisodeNFO generates the temporary Season 01 Episode 01 instruction NFO
// explaining to users that playing Episode 1 starts playback immediately and unlocks
// the remaining seasons and episodes in their library.
func WriteActivationEpisodeNFO(filePath, cleanTitle string) (bool, error) {
	nfoData := EpisodeNFO{
		Title:     ActivationPlaceholderTitle,
		Season:    models.ActivationSeasonNumber,
		Episode:   models.ActivationEpisodeNumber,
		Plot:      fmt.Sprintf("Press Play to start watching '%s'. Episode 1 will begin right away, and all remaining seasons and episodes will automatically appear in your library within moments.", cleanTitle),
		Watched:   false,
		PlayCount: 0,
		Runtime:   1,
	}
	return writeNFOData(filePath, nfoData)
}

func writeNFOData(filePath string, nfoStruct any) (bool, error) {
	output, err := xml.MarshalIndent(nfoStruct, "", "  ")
	if err != nil {
		return false, fmt.Errorf("failed to marshal NFO XML: %w", err)
	}

	xmlHeader := []byte(xml.Header + string(output))

	dir := filepath.Dir(filePath)
	if err := os.MkdirAll(dir, 0777); err != nil {
		return false, fmt.Errorf("failed to create NFO directory %s: %w", dir, err)
	}

	// Skip rewriting if content is identical so mtime stays preserved without triggering IN_ATTRIB
	if existingBytes, readErr := os.ReadFile(filePath); readErr == nil {
		if strings.TrimSpace(string(existingBytes)) == strings.TrimSpace(string(xmlHeader)) {
			return false, nil
		}
	}

	if err := os.WriteFile(filePath, xmlHeader, 0666); err != nil {
		return false, fmt.Errorf("failed to write NFO file %s: %w", filePath, err)
	}

	return true, nil
}
