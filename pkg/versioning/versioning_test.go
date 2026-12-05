package versioning

import (
	"testing"

	"dp2strm/pkg/models"
)

func TestClassifyMovieVersions(t *testing.T) {
	movies := []models.Movie{
		{
			StreamID:           1826821,
			Name:               "4K: The Thing (1982)",
			Year:               1982,
			CategoryName:       "4K Movies",
			ContainerExtension: "mp4",
		},
		{
			StreamID:           1608573,
			Name:               "The Thing (1982)",
			Year:               1982,
			CategoryName:       "Horror",
			ContainerExtension: "mkv",
		},
		{
			// Duplicate StreamID should be ignored
			StreamID:           1608573,
			Name:               "The Thing (1982)",
			Year:               1982,
			CategoryName:       "Horror",
			ContainerExtension: "mkv",
		},
	}

	versions := ClassifyMovieVersions(movies, "The Thing (1982)", 1982)
	if len(versions) != 2 {
		t.Fatalf("expected 2 versions, got %d", len(versions))
	}

	// Base must sort first with its own StreamID and container
	base := versions[0]
	if base.Quality != models.QualityBase || base.VariantKey != "base" || base.StreamID != 1608573 || base.Container != "mkv" {
		t.Errorf("unexpected base version: %+v", base)
	}
	if base.Filename != "The Thing (1982).strm" {
		t.Errorf("base filename = %q; want %q", base.Filename, "The Thing (1982).strm")
	}

	// 4K must come second with its distinct StreamID and container
	fourK := versions[1]
	if fourK.Quality != models.Quality4K || fourK.VariantKey != "4k" || fourK.StreamID != 1826821 || fourK.Container != "mp4" {
		t.Errorf("unexpected 4k version: %+v", fourK)
	}
	if fourK.Filename != "The Thing (1982) - 4K.strm" {
		t.Errorf("4k filename = %q; want %q", fourK.Filename, "The Thing (1982) - 4K.strm")
	}
}

func TestClassifyMovieVersionsSingle4KFallback(t *testing.T) {
	movies := []models.Movie{
		{
			StreamID:           555,
			Name:               "Dune 2160p",
			Year:               2021,
			CategoryName:       "4K",
			ContainerExtension: "mkv",
		},
	}

	versions := ClassifyMovieVersions(movies, "Dune", 2021)
	if len(versions) != 1 {
		t.Fatalf("expected 1 version, got %d", len(versions))
	}
	if versions[0].VariantKey != "base" || versions[0].Filename != "Dune (2021).strm" {
		t.Errorf("expected single 4K-only movie to map to base variant key and standard filename, got %+v", versions[0])
	}
}
