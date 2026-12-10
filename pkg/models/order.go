package models

import (
	"math"
	"strconv"
	"strings"
)

// DefaultIngestOrder defines the default global catalog prioritization hierarchy.
const DefaultIngestOrder = "recent,year,rating"

// ParseOrderTokens parses a comma-separated ordering specification into deduplicated,
// lowercased tokens. Empty input or "none"/"provider" marks explicitDisable=true.
func ParseOrderTokens(raw string, allowAlphabetical bool) (tokens []string, explicitDisable bool, invalid []string) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, true, nil
	}

	seen := make(map[string]bool)
	for _, part := range strings.Split(trimmed, ",") {
		tok := strings.ToLower(strings.TrimSpace(part))
		if tok == "" {
			continue
		}
		if tok == "none" || tok == "provider" {
			return nil, true, invalid
		}
		valid := tok == "recent" || tok == "year" || tok == "rating" || (allowAlphabetical && tok == "alphabetical")
		if !valid {
			invalid = append(invalid, tok)
			continue
		}
		if !seen[tok] {
			seen[tok] = true
			tokens = append(tokens, tok)
		}
	}

	if len(tokens) == 0 && len(invalid) == 0 {
		return nil, true, nil
	}
	return tokens, false, invalid
}

// NormalizeIngestOrder normalizes a raw INGEST_ORDER value to canonical CSV form
// (or "" when disabled/provider order) along with any ignored invalid tokens.
func NormalizeIngestOrder(raw string) (string, []string) {
	tokens, disabled, invalid := ParseOrderTokens(raw, false)
	if disabled {
		return "", invalid
	}
	return strings.Join(tokens, ","), invalid
}

// NormalizeAutoActivateOrder normalizes a raw AUTO_ACTIVATE_ORDER value.
// Empty input returns "" (inherit INGEST_ORDER), whereas "none"/"provider" returns "provider".
func NormalizeAutoActivateOrder(raw string) (string, []string) {
	if strings.TrimSpace(raw) == "" {
		return "", nil
	}
	tokens, disabled, invalid := ParseOrderTokens(raw, true)
	if disabled {
		return "provider", invalid
	}
	return strings.Join(tokens, ","), invalid
}

// ParseIngestOrder parses an ingest ordering spec into ordered field tokens (nil if disabled).
func ParseIngestOrder(spec string) []string {
	tokens, disabled, _ := ParseOrderTokens(spec, false)
	if disabled {
		return nil
	}
	return tokens
}

// ParseAutoActivateOrder parses an auto-activate ordering spec into ordered field tokens (nil if disabled).
func ParseAutoActivateOrder(spec string) []string {
	tokens, disabled, _ := ParseOrderTokens(spec, true)
	if disabled {
		return nil
	}
	return tokens
}

// ComputeSortKey packs the configured ordering fields into a non-negative 64-bit integer
// suitable for SQLite "ORDER BY sort_key DESC, id ASC" indexing.
// Bit budgets: recent=33 bits, year=12 bits, rating=10 bits (max 55 bits total).
func ComputeSortKey(orderFields []string, recentTS int64, year int, rating string) int64 {
	if len(orderFields) == 0 {
		return 0
	}

	var key int64
	var seen uint8
	for _, field := range orderFields {
		switch field {
		case "recent":
			if seen&1 != 0 {
				continue
			}
			seen |= 1
			val := clampInt64(recentTS, 0, (1<<33)-1)
			key = (key << 33) | val
		case "year":
			if seen&2 != 0 {
				continue
			}
			seen |= 2
			val := clampInt64(int64(year), 0, (1<<12)-1)
			key = (key << 12) | val
		case "rating":
			if seen&4 != 0 {
				continue
			}
			seen |= 4
			val := parseRatingScaled(rating)
			key = (key << 10) | val
		}
	}
	return key
}

func clampInt64(v, minVal, maxVal int64) int64 {
	if v < minVal {
		return minVal
	}
	if v > maxVal {
		return maxVal
	}
	return v
}

func parseRatingScaled(raw string) int64 {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0
	}
	if idx := strings.IndexByte(s, '/'); idx >= 0 {
		s = strings.TrimSpace(s[:idx])
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f <= 0 {
		return 0
	}
	if f > 10.0 && f <= 100.0 {
		f /= 10.0
	}
	if f > 10.0 {
		f = 10.0
	}
	return clampInt64(int64(math.Round(f*100)), 0, 1000)
}
