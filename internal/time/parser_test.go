package time

import (
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseTime(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	rfc := now.Format(time.RFC3339)
	ms := now.UnixMilli()

	t.Run("RFC3339 string", func(t *testing.T) {
		parsed, err := ParseTime(rfc)
		require.NoError(t, err)
		assert.True(t, parsed.Equal(now))
	})

	t.Run("UNIX ms as string", func(t *testing.T) {
		parsed, err := ParseTime(strconv.FormatInt(ms, 10))
		require.NoError(t, err)
		assert.True(t, parsed.Equal(now))
	})

	t.Run("UNIX ms as float64", func(t *testing.T) {
		parsed, err := ParseTime(float64(ms))
		require.NoError(t, err)
		assert.True(t, parsed.Equal(now))
	})

	t.Run("UNIX ms as int64", func(t *testing.T) {
		parsed, err := ParseTime(int64(ms))
		require.NoError(t, err)
		assert.True(t, parsed.Equal(now))
	})

	t.Run("empty string returns zero time", func(t *testing.T) {
		parsed, err := ParseTime("")
		require.NoError(t, err)
		assert.True(t, parsed.IsZero())
	})

	t.Run("nil returns zero time", func(t *testing.T) {
		parsed, err := ParseTime(nil)
		require.NoError(t, err)
		assert.True(t, parsed.IsZero())
	})

	t.Run("invalid string", func(t *testing.T) {
		_, err := ParseTime("notatime")
		assert.Error(t, err)
	})

	t.Run("invalid type", func(t *testing.T) {
		_, err := ParseTime([]byte("123"))
		assert.Error(t, err)
	})
}

func TestParseDurationDefault(t *testing.T) {
	const def = 30 * time.Second

	t.Run("empty string returns default", func(t *testing.T) {
		assert.Equal(t, def, ParseDurationDefault("", def))
	})

	t.Run("valid Go duration string", func(t *testing.T) {
		assert.Equal(t, 1500*time.Millisecond, ParseDurationDefault("1500ms", def))
		assert.Equal(t, 2*time.Minute+5*time.Second, ParseDurationDefault("2m5s", def))
	})

	t.Run("invalid string returns default", func(t *testing.T) {
		assert.Equal(t, def, ParseDurationDefault("not-a-duration", def))
		assert.Equal(t, def, ParseDurationDefault("10", def)) // missing unit
	})

	t.Run("non-positive duration returns default", func(t *testing.T) {
		assert.Equal(t, def, ParseDurationDefault("0s", def))
		assert.Equal(t, def, ParseDurationDefault("-5s", def))
	})
}

func TestParseDuration_Parser(t *testing.T) {
	t.Run("ISO8601 string", func(t *testing.T) {
		out, err := ParseDuration("PT1H2M3.004S")
		require.NoError(t, err)
		assert.Equal(t, "PT1H2M3.004S", out)
	})

	t.Run("Go duration string", func(t *testing.T) {
		out, err := ParseDuration("1h2m3s4ms")
		require.NoError(t, err)
		assert.Equal(t, "PT1H2M3.004S", out)
	})

	t.Run("ms as string", func(t *testing.T) {
		out, err := ParseDuration("1234")
		require.NoError(t, err)
		assert.Equal(t, "PT1.234S", out)
	})

	t.Run("ms as float64", func(t *testing.T) {
		out, err := ParseDuration(float64(1500))
		require.NoError(t, err)
		assert.Equal(t, "PT1.500S", out)
	})

	t.Run("ms as int64", func(t *testing.T) {
		out, err := ParseDuration(int64(2000))
		require.NoError(t, err)
		assert.Equal(t, "PT2S", out)
	})

	t.Run("empty string returns empty", func(t *testing.T) {
		out, err := ParseDuration("")
		require.NoError(t, err)
		assert.Empty(t, out)
	})

	t.Run("nil returns zero duration", func(t *testing.T) {
		out, err := ParseDuration(nil)
		require.NoError(t, err)
		assert.Equal(t, zeroDuration, out)
	})

	t.Run("invalid string", func(t *testing.T) {
		_, err := ParseDuration("notaduration")
		assert.Error(t, err)
	})

	t.Run("invalid type", func(t *testing.T) {
		_, err := ParseDuration([]byte("123"))
		assert.Error(t, err)
	})

	t.Run("ms as float64 drops a fraction of a millisecond", func(t *testing.T) {
		out, err := ParseDuration(1500.9)
		require.NoError(t, err)
		assert.Equal(t, "PT1.500S", out)
	})

	t.Run("largest representable ms", func(t *testing.T) {
		want := Duration{Time: time.Duration(maxDurationMs) * time.Millisecond}.String()
		for _, in := range []any{strconv.FormatInt(maxDurationMs, 10), maxDurationMs, float64(maxDurationMs)} {
			out, err := ParseDuration(in)
			require.NoError(t, err, "input %v", in)
			assert.Equal(t, want, out, "input %v", in)
		}
	})

	t.Run("rejects ms that would overflow a duration", func(t *testing.T) {
		tc := []any{
			strconv.FormatInt(maxDurationMs+1, 10),
			maxDurationMs + 1,
			int64(math.MaxInt64),
			float64(maxDurationMs + 1),
			1e300,
			math.Inf(1),
		}
		for _, in := range tc {
			_, err := ParseDuration(in)
			require.Error(t, err, "input %v", in)
			assert.ErrorIs(t, err, errDurationTooLarge, "input %v", in)
		}
	})

	t.Run("rejects negative ms", func(t *testing.T) {
		tc := []any{
			"-1",
			int64(-1),
			float64(-1),
			-0.5,
			math.Inf(-1),
			int64(math.MinInt64),
		}
		for _, in := range tc {
			_, err := ParseDuration(in)
			require.Error(t, err, "input %v", in)
			assert.ErrorIs(t, err, errDurationNegative, "input %v", in)
		}
	})

	t.Run("rejects NaN", func(t *testing.T) {
		_, err := ParseDuration(math.NaN())
		require.Error(t, err)
	})
}
