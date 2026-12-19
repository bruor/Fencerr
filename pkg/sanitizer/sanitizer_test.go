package sanitizer

import (
	"strings"
	"testing"
)

func TestStripLanguageTag(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{"Breaking Bad [EN]", "Breaking Bad"},
		{"Le Bureau (2015) [FR]", "Le Bureau (2015)"},
		{"Movie [en]", "Movie [en]"}, // lowercase not Dispatcharr xc_language_suffix
		{"The Thing (1982)", "The Thing (1982)"},
	}
	for _, tt := range tests {
		if got := StripLanguageTag(tt.input); got != tt.want {
			t.Errorf("StripLanguageTag(%q) = %q; want %q", tt.input, got, tt.want)
		}
	}
}

func TestCleanTitle(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"4K: The Thing (1982)", "The Thing (1982)"},
		{"Avatar 2160p UHD HDR", "Avatar"},
		{"The Movie 1080p HEVC WEB-DL", "The Movie"},
		{"Plain Title (2020)", "Plain Title (2020)"},
		{"+1 (2013)", "+1 (2013)"},
		{"Yahoo+ (2022) (2022)", "Yahoo+ (2022)"},
		{"#Horror (2015) (2015)", "#Horror (2015)"},
		{"102 Dalmatians (2000) (2000)", "102 Dalmatians (2000)"},
		{"Deep Purple California Jam 1974 (1974) (1974)", "Deep Purple California Jam 1974 (1974)"},
		{"Bracketed Year [2022] (2022)", "Bracketed Year (2022)"},
		{"Fantasia 2000 (2000)", "Fantasia 2000 (2000)"},
		{"Fear Street 1978 (2021)", "Fear Street 1978 (2021)"},
	}

	for _, tt := range tests {
		got := CleanTitle(tt.input)
		if got != tt.expected {
			t.Errorf("CleanTitle(%q) = %q; want %q", tt.input, got, tt.expected)
		}
	}
}

func TestBuildFolderName(t *testing.T) {
	tests := []struct {
		title    string
		year     int
		tmdbID   string
		imdbID   string
		expected string
	}{
		{"The Thing", 1982, "1091", "", "The Thing (1982) [tmdbid=1091]"},
		{"The Thing (1982)", 1982, "1091", "", "The Thing (1982) [tmdbid=1091]"},
		{"Becoming", 2020, "699280", "", "Becoming (2020) [tmdbid=699280]"},
		{"Becoming", 2020, "526052", "", "Becoming (2020) [tmdbid=526052]"},
		{"The Hunting Wives", 2025, "", "tt31038430", "The Hunting Wives (2025) [imdbid=tt31038430]"},
		{CleanTitle("Yahoo+ (2022) (2022)"), 2022, "1002442", "", "Yahoo+ (2022) [tmdbid=1002442]"},
		{CleanTitle("102 Dalmatians (2000) (2000)"), 2000, "10481", "", "102 Dalmatians (2000) [tmdbid=10481]"},
	}

	for _, tt := range tests {
		got := BuildFolderName(tt.title, tt.year, tt.tmdbID, tt.imdbID)
		if got != tt.expected {
			t.Errorf("BuildFolderName(%q, %d, %q, %q) = %q; want %q", tt.title, tt.year, tt.tmdbID, tt.imdbID, got, tt.expected)
		}
	}
}

func TestCleanEpisodeTitle(t *testing.T) {
	tests := []struct {
		epName     string
		seriesName string
		season     int
		episode    int
		expected   string
	}{
		{"#RichKids of Beverly Hills (2014) - S01E01 - #WelcometoBH", "#RichKids of Beverly Hills (2014)", 1, 1, "#WelcometoBH"},
		{"007 Road to a Million - S01E01 - EPISODE ONE", "007 Road to a Million", 1, 1, "EPISODE ONE"},
		{"Episode 1", "Sample Show", 1, 1, "Episode 1"},
	}

	for _, tt := range tests {
		got := CleanEpisodeTitle(tt.epName, tt.seriesName, tt.season, tt.episode)
		if got != tt.expected {
			t.Errorf("CleanEpisodeTitle(%q, %q, %d, %d) = %q; want %q", tt.epName, tt.seriesName, tt.season, tt.episode, got, tt.expected)
		}
	}
}

func TestStripYearFromTitle(t *testing.T) {
	tests := []struct {
		title    string
		year     int
		expected string
	}{
		{"Avatar (2009)", 2009, "Avatar"},
		{"Avatar 4K (2009)", 2009, "Avatar"},
		{"Yahoo+ (2022) (2022)", 2022, "Yahoo+"},
		{"Breaking Bad (2008)", 2008, "Breaking Bad"},
		{"Fantasia 2000 (2000)", 2000, "Fantasia 2000"},
		{"Fantasia 2000", 2000, "Fantasia 2000"},
		{"Fear Street 1978 (2021)", 2021, "Fear Street 1978"},
		{"102 Dalmatians (2000) (2000)", 2000, "102 Dalmatians"},
		{"+1 (2013)", 2013, "+1"},
		{"(2012)", 2012, "(2012)"},
		{"Inside: USA (2025)", 2025, "Inside: USA"},
		{"#1 Happy Family USA (2025)", 2025, "#1 Happy Family USA"},
		{"Plain Title", 2020, "Plain Title"},
	}

	for _, tt := range tests {
		got := StripYearFromTitle(tt.title, tt.year)
		if got != tt.expected {
			t.Errorf("StripYearFromTitle(%q, %d) = %q; want %q", tt.title, tt.year, got, tt.expected)
		}
	}
}

func TestGetLegacyFolderCandidates(t *testing.T) {
	cands1 := GetLegacyFolderCandidates("Girl from the North Country (2024)", 2024)
	cands1Map := make(map[string]bool)
	for _, c := range cands1 {
		cands1Map[c] = true
	}
	if !cands1Map["Girl from the North Country (2024)"] {
		t.Errorf("Expected 'Girl from the North Country (2024)' in candidates, got %v", cands1)
	}
	if !cands1Map["Girl from the North Country"] {
		t.Errorf("Expected 'Girl from the North Country' in candidates, got %v", cands1)
	}
	if cands1Map["Girl from the North Country (2024) (2024)"] {
		t.Errorf("Unexpected double-year candidate in %v", cands1)
	}

	cands2 := GetLegacyFolderCandidates("Girl from the North Country", 2024)
	cands2Map := make(map[string]bool)
	for _, c := range cands2 {
		cands2Map[c] = true
	}
	if !cands2Map["Girl from the North Country (2024)"] || !cands2Map["Girl from the North Country"] {
		t.Errorf("Expected both year and bare candidates, got %v", cands2)
	}

	cands3 := GetLegacyFolderCandidates("Dark Beauty", 0)
	if len(cands3) != 1 || cands3[0] != "Dark Beauty" {
		t.Errorf("Expected ['Dark Beauty'], got %v", cands3)
	}
}

func TestBuildMovieFilename(t *testing.T) {
	if got := BuildMovieFilename("Girl from the North Country (2024)", 2024); got != "Girl from the North Country (2024).strm" {
		t.Errorf("BuildMovieFilename with year got %q, want %q", got, "Girl from the North Country (2024).strm")
	}
	if got := BuildMovieFilename("Girl from the North Country", 2024); got != "Girl from the North Country (2024).strm" {
		t.Errorf("BuildMovieFilename without year got %q, want %q", got, "Girl from the North Country (2024).strm")
	}
	if got := BuildMovieFilename("Dark Beauty", 0); got != "Dark Beauty.strm" {
		t.Errorf("BuildMovieFilename year 0 got %q, want %q", got, "Dark Beauty.strm")
	}
}

func TestSanitizeFileNameAndBuildFolderName_TraversalAndLength(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{".", ""},
		{"..", ""},
		{"...   ...", ""},
		{"../etc", "etc"},
		{"  ..hidden..  ", "hidden"},
	}
	for _, tc := range cases {
		if got := SanitizeFileName(tc.in); got != tc.want {
			t.Errorf("SanitizeFileName(%q) = %q; want %q", tc.in, got, tc.want)
		}
	}

	long := strings.Repeat("a", 300)
	sanitizedLong := SanitizeFileName(long)
	if len(sanitizedLong) > maxSanitizedBytes {
		t.Errorf("SanitizeFileName(300 bytes) len = %d; want <= %d", len(sanitizedLong), maxSanitizedBytes)
	}

	if got := BuildFolderName("..", 0, ""); got != "Unknown" {
		t.Errorf("BuildFolderName('..', 0, '') = %q; want 'Unknown'", got)
	}
	if got := BuildFolderName(".", 0, ""); got != "Unknown" {
		t.Errorf("BuildFolderName('.', 0, '') = %q; want 'Unknown'", got)
	}
	if got := BuildFolderName("..", 2024, "123"); got != "Unknown (2024) [tmdbid=123]" {
		t.Errorf("BuildFolderName('..', 2024, '123') = %q; want 'Unknown (2024) [tmdbid=123]'", got)
	}
}

func TestBuildMovieVariantFilenameAndFolderCandidates(t *testing.T) {
	cases := []struct {
		title, key, quality, want string
		year                      int
	}{
		{"Dune", "base", "Base", "Dune (2021).strm", 2021},
		{"Dune (2021)", "", "", "Dune (2021).strm", 2021},
		{"Dune", "4k", "4K", "Dune (2021) - 4K.strm", 2021},
		{"Dune", "4k-2", "4K", "Dune (2021) - 4K (2).strm", 2021},
		{"Dune", "version2", "Base", "Dune (2021) - Version 2.strm", 2021},
		{"Dune", "hdr", "Base", "Dune (2021) - hdr.strm", 2021},
		{"Dark Beauty", "4k", "4K", "Dark Beauty - 4K.strm", 0},
	}
	for _, tc := range cases {
		if got := BuildMovieVariantFilename(tc.title, tc.year, tc.key, tc.quality); got != tc.want {
			t.Errorf("BuildMovieVariantFilename(%q, %d, %q, %q) = %q; want %q", tc.title, tc.year, tc.key, tc.quality, got, tc.want)
		}
	}

	cands := CandidateFolderNames("Avatar (2009) [tmdbid=19995]", "Avatar (2009)", "Avatar (2009)", 2009)
	if len(cands) != 3 || cands[0] != "Avatar (2009) [tmdbid=19995]" || cands[1] != "Avatar (2009)" || cands[2] != "Avatar" {
		t.Fatalf("unexpected CandidateFolderNames: %v", cands)
	}
	set := map[string]bool{"Avatar": true}
	if !FolderExistsInSet(set, "Avatar (2009) [tmdbid=19995]", "", "Avatar (2009)", 2009) {
		t.Errorf("expected FolderExistsInSet to match legacy bare folder")
	}
	if FolderExistsInSet(set, "Other (2020) [tmdbid=1]", "", "Other", 2020) {
		t.Errorf("expected FolderExistsInSet to return false for unrelated item")
	}
}
