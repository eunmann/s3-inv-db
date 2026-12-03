// Package humanfmt provides human-readable formatting for bytes, durations, and throughput.
package humanfmt

import (
	"fmt"
	"math"
	"strconv"
	"time"
)

// Binary (IEC) units for bytes.
const (
	KiB = 1024
	MiB = 1024 * KiB
	GiB = 1024 * MiB
	TiB = 1024 * GiB
	PiB = 1024 * TiB
	EiB = 1024 * PiB
)

// Bytes formats a byte count using IEC binary units (KiB, MiB, GiB, TiB).
// Returns a compact human-readable string like "1.23 GiB".
func Bytes(b int64) string {
	if b < 0 {
		return fmt.Sprintf("%d B", b)
	}

	return formatBytes(uint64(b))
}

// BytesUint64 is like Bytes but for uint64. Computes natively rather
// than casting through int64 so values above 2^63 don't underflow.
func BytesUint64(b uint64) string {
	return formatBytes(b)
}

// formatBytes picks the unit after rounding to two decimals, so a value just
// under a boundary prints as "1.00 TiB", not "1024.00 GiB". EiB is the top
// unit: a uint64 never reaches 1024 EiB.
func formatBytes(b uint64) string {
	if b < KiB {
		return fmt.Sprintf("%d B", b)
	}

	v := float64(b)
	for _, unit := range [...]string{"KiB", "MiB", "GiB", "TiB", "PiB"} {
		v /= KiB
		if roundedFixed(v, 2) < KiB {
			return fmt.Sprintf("%.2f %s", v, unit)
		}
	}

	return fmt.Sprintf("%.2f EiB", v/KiB)
}

// roundedFixed returns v as fmt's %.<decimals>f prints it.
func roundedFixed(v float64, decimals int) float64 {
	r, err := strconv.ParseFloat(strconv.FormatFloat(v, 'f', decimals, 64), 64)
	if err != nil {
		return v
	}

	return r
}

// Duration formats a time.Duration using compact human-readable units.
// Examples: "1.23s", "45.6ms", "789µs", "1m30s", "2h15m".
func Duration(d time.Duration) string {
	if d < 0 {
		return d.String()
	}

	d = roundToDisplayPrecision(d)

	switch {
	case d >= time.Hour:
		h := d / time.Hour
		m := (d % time.Hour) / time.Minute
		if m == 0 {
			return fmt.Sprintf("%dh", h)
		}

		return fmt.Sprintf("%dh%dm", h, m)
	case d >= time.Minute:
		m := d / time.Minute
		s := (d % time.Minute) / time.Second
		if s == 0 {
			return fmt.Sprintf("%dm", m)
		}

		return fmt.Sprintf("%dm%ds", m, s)
	case d >= time.Second:
		return fmt.Sprintf("%.2fs", d.Seconds())
	case d >= time.Millisecond:
		return fmt.Sprintf("%.1fms", float64(d)/float64(time.Millisecond))
	case d >= time.Microsecond:
		return fmt.Sprintf("%.1fµs", float64(d)/float64(time.Microsecond))
	default:
		return fmt.Sprintf("%dns", d.Nanoseconds())
	}
}

// roundToDisplayPrecision rounds a sub-minute duration to the decimals its
// unit prints, so one just under a boundary moves up ("999.96ms" → "1.00s")
// instead of printing "1000.0ms". Minutes and hours truncate, so they are
// left alone.
func roundToDisplayPrecision(d time.Duration) time.Duration {
	switch {
	case d >= time.Minute:
		return d
	case d >= time.Second:
		return d.Round(10 * time.Millisecond)
	case d >= time.Millisecond:
		return d.Round(100 * time.Microsecond)
	case d >= time.Microsecond:
		return d.Round(100 * time.Nanosecond)
	default:
		return d
	}
}

// Count renders an integer for human display.
//
//   - < 0     → plain decimal
//   - 0–999   → plain decimal with grouping commas
//   - 1,000+  → "X.YK" / "X.YM" / "X.YB" / "X.YT" / "X.YP", one decimal,
//     half-away-from-zero
//
// Examples: "789", "1.2K", "12.5K", "1.0M", "2.5B", "3.7T", "1.0P".
func Count(n int64) string {
	if n < 0 {
		return strconv.FormatInt(n, 10)
	}
	if n < kCutoff {
		return formatWithCommas(n)
	}

	return formatLargeCount(uint64(n))
}

const kCutoff = 1000

// formatLargeCount picks the suffix after rounding to one decimal, so 999,999
// prints as "1.0M", not "1000.0K". P is the top suffix: a uint64 never reaches
// 1000 P.
func formatLargeCount(n uint64) string {
	f := float64(n)
	div := float64(kCutoff)
	for _, suffix := range [...]string{"K", "M", "B", "T"} {
		if r := roundTenths(f / div); r < kCutoff {
			return fmt.Sprintf("%.1f%s", r, suffix)
		}
		div *= kCutoff
	}

	return fmt.Sprintf("%.1fP", roundTenths(f/div))
}

func roundTenths(v float64) float64 {
	return math.Round(v*10) / 10
}

// formatWithCommas renders a non-negative int64 with thousands separators.
func formatWithCommas(n int64) string {
	s := strconv.FormatInt(n, 10)
	if len(s) <= 3 {
		return s
	}
	first := len(s) % 3
	if first == 0 {
		first = 3
	}
	out := make([]byte, 0, len(s)+(len(s)-1)/3)
	out = append(out, s[:first]...)
	for i := first; i < len(s); i += 3 {
		out = append(out, ',')
		out = append(out, s[i:i+3]...)
	}

	return string(out)
}

// RunTimestamp reformats an S3-Inventory run folder name into a more
// readable label. AWS writes runs as "YYYY-MM-DDTHH-MMZ" (or with
// trailing seconds); humans read "YYYY-MM-DD HH:MM UTC" much faster.
// Falls back to the input unchanged when it doesn't match either
// layout — defensive for ad-hoc inventory names.
func RunTimestamp(raw string) string {
	for _, layout := range []string{"2006-01-02T15-04-05Z", "2006-01-02T15-04Z"} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t.UTC().Format("2006-01-02 15:04 UTC")
		}
	}

	return raw
}

// CountUint64 is like Count but for uint64. Computes natively rather
// than casting through int64 so values above 2^63 don't underflow.
func CountUint64(n uint64) string {
	if n < kCutoff {
		return strconv.FormatUint(n, 10)
	}

	return formatLargeCount(n)
}
