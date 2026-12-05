package versioning

import (
	"fmt"
	"sort"
	"strings"

	"dp2strm/pkg/models"
	"dp2strm/pkg/sanitizer"
)

// ClassifyMovieVersions processes one or more XC movie streams belonging to the same
// canonical movie (e.g. a 1080p stream and a 4K stream) and returns classified StreamVersion
// entries with distinct StreamIDs, VariantKeys, and Emby multi-version filenames.
func ClassifyMovieVersions(movies []models.Movie, cleanTitle string, year int) []models.StreamVersion {
	if len(movies) == 0 {
		return nil
	}

	type tempStream struct {
		movie   models.Movie
		quality models.QualityTier
	}

	seenIDs := make(map[int]bool, len(movies))
	tempStreams := make([]tempStream, 0, len(movies))
	for _, mv := range movies {
		if mv.StreamID <= 0 || seenIDs[mv.StreamID] {
			continue
		}
		seenIDs[mv.StreamID] = true
		tier := classifyQuality(mv.CategoryName, mv.Name)
		tempStreams = append(tempStreams, tempStream{
			movie:   mv,
			quality: tier,
		})
	}
	if len(tempStreams) == 0 {
		return nil
	}

	// Deterministic order: Base streams first (lowest StreamID), then 4K streams (lowest StreamID).
	sort.SliceStable(tempStreams, func(i, j int) bool {
		if tempStreams[i].quality != tempStreams[j].quality {
			return tempStreams[i].quality == models.QualityBase
		}
		return tempStreams[i].movie.StreamID < tempStreams[j].movie.StreamID
	})

	bareTitle := sanitizer.StripYearFromTitle(cleanTitle, year)
	safeBaseName := sanitizer.SanitizeFileName(bareTitle)
	if safeBaseName == "" {
		safeBaseName = sanitizer.SanitizeFileName(cleanTitle)
	}
	yearStr := ""
	if year > 0 {
		yearStr = fmt.Sprintf(" (%d)", year)
	}

	results := make([]models.StreamVersion, 0, len(tempStreams))
	baseCount := 0
	fourKCount := 0

	for _, ts := range tempStreams {
		var suffix string
		var varKey string
		if ts.quality == models.QualityBase {
			if baseCount == 0 {
				suffix = ""
				varKey = "base"
			} else {
				suffix = fmt.Sprintf(" - Version %d", baseCount+1)
				varKey = fmt.Sprintf("version%d", baseCount+1)
			}
			baseCount++
		} else {
			if fourKCount == 0 {
				// If a movie ONLY exists in 4K, Emby expects at least one base or - 4K file;
				// keeping "base" key if no non-4K exists ensures /play/movie/<id> resolves without /4k.
				if baseCount == 0 && len(tempStreams) == 1 {
					suffix = ""
					varKey = "base"
				} else {
					suffix = " - 4K"
					varKey = "4k"
				}
			} else {
				suffix = fmt.Sprintf(" - 4K (%d)", fourKCount+1)
				varKey = fmt.Sprintf("4k-%d", fourKCount+1)
			}
			fourKCount++
		}

		ext := strings.TrimPrefix(strings.TrimSpace(ts.movie.ContainerExtension), ".")
		if ext == "" {
			ext = "mkv"
		}

		filename := fmt.Sprintf("%s%s%s.strm", safeBaseName, yearStr, suffix)
		results = append(results, models.StreamVersion{
			StreamID:   ts.movie.StreamID,
			Container:  ext,
			Quality:    ts.quality,
			VariantKey: varKey,
			Filename:   filename,
		})
	}

	return results
}

func classifyQuality(catName, rawName string) models.QualityTier {
	upperCat := strings.ToUpper(catName)
	upperName := strings.ToUpper(rawName)

	if strings.Contains(upperCat, "4K") || strings.Contains(upperCat, "2160") || strings.Contains(upperCat, "UHD") {
		return models.Quality4K
	}
	if strings.Contains(upperName, "4K") || strings.Contains(upperName, "2160") || strings.Contains(upperName, "UHD") {
		return models.Quality4K
	}
	return models.QualityBase
}
