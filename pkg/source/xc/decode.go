package xc

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"

	"dp2strm/pkg/sanitizer"
)

// FlexString unmarshals JSON strings, numbers, booleans, or null into a Go string.
type FlexString string

func (f *FlexString) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*f = ""
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		if strings.EqualFold(strings.TrimSpace(s), "null") {
			*f = ""
			return nil
		}
		*f = FlexString(s)
		return nil
	}
	*f = FlexString(string(trimmed))
	return nil
}

// FlexInt unmarshals integers, floats, numeric strings, empty strings, or null into int.
type FlexInt int

func (f *FlexInt) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*f = 0
		return nil
	}
	var s string
	if trimmed[0] == '"' {
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
	} else {
		s = string(trimmed)
	}
	s = strings.TrimSpace(s)
	if s == "" || strings.EqualFold(s, "null") {
		*f = 0
		return nil
	}
	if i, err := strconv.Atoi(s); err == nil {
		*f = FlexInt(i)
		return nil
	}
	if fl, err := strconv.ParseFloat(s, 64); err == nil {
		*f = FlexInt(int(fl))
		return nil
	}
	*f = 0
	return nil
}

// FlexIntSlice unmarshals JSON arrays of ints/strings, single ints/strings, empty strings, or null into []FlexInt.
type FlexIntSlice []FlexInt

func (f *FlexIntSlice) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*f = nil
		return nil
	}
	if trimmed[0] == '[' {
		var list []FlexInt
		if err := json.Unmarshal(trimmed, &list); err != nil {
			return err
		}
		*f = list
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		s = strings.TrimSpace(s)
		if s == "" || strings.EqualFold(s, "null") {
			*f = nil
			return nil
		}
	}
	var single FlexInt
	if err := single.UnmarshalJSON(trimmed); err != nil {
		return err
	}
	*f = FlexIntSlice{single}
	return nil
}

// FlexInt64 unmarshals integers, floats, numeric strings, or null into int64.
type FlexInt64 int64

func (f *FlexInt64) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*f = 0
		return nil
	}
	var s string
	if trimmed[0] == '"' {
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
	} else {
		s = string(trimmed)
	}
	s = strings.TrimSpace(s)
	if s == "" || strings.EqualFold(s, "null") {
		*f = 0
		return nil
	}
	if i, err := strconv.ParseInt(s, 10, 64); err == nil {
		*f = FlexInt64(i)
		return nil
	}
	if fl, err := strconv.ParseFloat(s, 64); err == nil {
		*f = FlexInt64(int64(fl))
		return nil
	}
	*f = 0
	return nil
}

// FlexBool unmarshals booleans, integers (0/1), numeric strings ("0"/"1"), or string booleans.
type FlexBool bool

func (f *FlexBool) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*f = false
		return nil
	}
	if bytes.Equal(trimmed, []byte("true")) {
		*f = true
		return nil
	}
	if bytes.Equal(trimmed, []byte("false")) {
		*f = false
		return nil
	}
	var s string
	if trimmed[0] == '"' {
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
	} else {
		s = string(trimmed)
	}
	v := strings.ToLower(strings.TrimSpace(s))
	switch v {
	case "1", "true", "yes":
		*f = true
	default:
		*f = false
	}
	return nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func extractYear(explicit int, releaseDates []string, rawName string) int {
	if explicit >= 1800 && explicit <= 2200 {
		return explicit
	}
	for _, rd := range releaseDates {
		rd = strings.TrimSpace(rd)
		if len(rd) >= 4 {
			if y, err := strconv.Atoi(rd[:4]); err == nil && y >= 1800 && y <= 2200 {
				return y
			}
		}
	}
	_, parsedYear := sanitizer.ExtractYearAndTitle(rawName)
	if parsedYear >= 1800 && parsedYear <= 2200 {
		return parsedYear
	}
	return 0
}
