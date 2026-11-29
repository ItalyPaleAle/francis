package time

import (
	"errors"
	"math"
	"strconv"
	"time"
)

// ParseTime parses an input as time, supporting:
// - Timestamps formatted as RFC3339/ISO8601
// - UNIX timestamps, in milliseconds, parsed from numbers or strings
// This method is optimized to be used in a custom JSON unmarshaler.
func ParseTime(val any) (t time.Time, err error) {
	switch x := val.(type) {
	case string:
		// If it's an empty string, assume it's the zero time
		if x == "" {
			return time.Time{}, nil
		}

		// Try to parse the string as a UNIX timestamp (in t)
		ms, err := strconv.ParseInt(x, 10, 64)
		if err == nil {
			return time.UnixMilli(ms), nil
		}

		// Try to parse as RFC339/ISO8601 (standard for JSON)
		t, err = time.Parse(time.RFC3339, x)
		if err == nil {
			return t, nil
		}

		return time.Time{}, errors.New("invalid time string")
	case float64:
		return time.UnixMilli(int64(x)), nil
	case int64:
		return time.UnixMilli(x), nil
	case nil:
		// Zero time
		return time.Time{}, nil
	default:
		return time.Time{}, errors.New("invalid type")
	}
}

// ParseDurationDefault parses a Go duration string, returning def when the string is empty
// If the string is non-empty but invalid, or parses to a non-positive duration, def is returned as well
func ParseDurationDefault(s string, def time.Duration) time.Duration {
	if s == "" {
		return def
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return def
	}
	return d
}

// ParseDuration parses an input as a time duration, supporting:
// - Duration formatted as ISO8601 strings
// - Go duration strings
// - Number of milliseconds, parsed from numbers or strings
// It returns a duration always formatted as ISO8601 string.
// This method is optimized to be used in a custom JSON unmarshaler.
func ParseDuration(val any) (string, error) {
	var dur Duration

	switch x := val.(type) {
	case string:
		// If it's an empty string, no duration
		if x == "" {
			return "", nil
		}

		// Try parsing as a number, indicating a number of ms
		ms, err := strconv.ParseInt(x, 10, 64)
		if err == nil {
			dur, err = msDuration(ms)
			if err != nil {
				return "", err
			}

			return dur.String(), nil
		}

		// Try to parse as a duration string
		dur, err = ParseDurationString(x)
		if err == nil {
			return dur.String(), nil
		}

		return "", errors.New("invalid duration string")
	case float64:
		// A fraction of a millisecond is dropped, and the range is checked before converting since a NaN, infinite, or out-of-range float has no defined int64 value
		ms := math.Trunc(x)
		switch {
		case math.IsNaN(x):
			return "", errors.New("duration is not a number")
		case x < 0:
			return "", errDurationNegative
		case ms > float64(maxDurationMs):
			return "", errDurationTooLarge
		}

		d, err := msDuration(int64(ms))
		if err != nil {
			return "", err
		}

		return d.String(), nil
	case int64:
		d, err := msDuration(x)
		if err != nil {
			return "", err
		}

		return d.String(), nil
	case nil:
		return zeroDuration, nil
	default:
		return "", errors.New("invalid type")
	}
}

// maxDurationMs is the largest number of milliseconds a time.Duration can hold
const maxDurationMs = int64(math.MaxInt64 / int64(time.Millisecond))

var (
	errDurationNegative = errors.New("duration cannot be negative")
	errDurationTooLarge = errors.New("duration is too large")
)

// msDuration converts a number of milliseconds to a Duration
// A negative value isn't representable as an ISO8601 duration, and one beyond maxDurationMs would overflow time.Duration and wrap around, so both are rejected
func msDuration(ms int64) (Duration, error) {
	switch {
	case ms < 0:
		return Duration{}, errDurationNegative
	case ms > maxDurationMs:
		return Duration{}, errDurationTooLarge
	default:
		return Duration{Time: time.Duration(ms) * time.Millisecond}, nil
	}
}
