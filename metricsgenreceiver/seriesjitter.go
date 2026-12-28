package metricsgenreceiver

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// timestampJitterPerSeries is the value of `timestamp_jitter` that gives every series its own stable phase
// offset inside the interval plus a small per-sample wobble, instead of one shared timestamp per batch.
const timestampJitterPerSeries = "per_series"

// perSeriesWobble is the width of the per-sample wobble. It is shrunk for intervals shorter than 2s.
const perSeriesWobble = time.Second

// seriesJitter holds the stable jitter seed of every data point of one scenario instance.
// The seeds depend on the full label set, so they are computed on the first tick, when the
// instance's labels are known, and reused afterwards. An instance is only ever produced by
// one goroutine at a time, so no locking is needed.
type seriesJitter struct {
	seeds []uint64
	ready bool
}

// seed returns the jitter seed of data point idx, computing it from the labels on the first tick.
func (j *seriesJitter) seed(idx int, seed int64, name string, res, attrs pcommon.Map) uint64 {
	if j.ready {
		return j.seeds[idx]
	}
	if idx != len(j.seeds) {
		// data points are visited in order; anything else is a bug in the caller.
		panic(fmt.Sprintf("series jitter: data point %d visited out of order (have %d)", idx, len(j.seeds)))
	}
	s := seriesJitterSeed(seed, name, res, attrs)
	j.seeds = append(j.seeds, s)
	return s
}

// finish marks the first pass over the instance as complete.
func (j *seriesJitter) finish() { j.ready = true }

// seriesJitterSeed hashes the generator seed and the sorted label pairs (SHA-256, parts joined by 0x1f,
// first 8 bytes big-endian), so a series keeps its phase for as long as its labels do.
func seriesJitterSeed(seed int64, name string, res, attrs pcommon.Map) uint64 {
	labels := map[string]string{"__name__": name}
	res.Range(func(k string, v pcommon.Value) bool { labels[k] = v.AsString(); return true })
	attrs.Range(func(k string, v pcommon.Value) bool { labels[k] = v.AsString(); return true })
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var sb strings.Builder
	sb.WriteString(strconv.FormatInt(seed, 10))
	sb.WriteString("\x1fts_jitter")
	for _, k := range keys {
		sb.WriteString("\x1f" + k + "\x1f" + labels[k])
	}
	sum := sha256.Sum256([]byte(sb.String()))
	return binary.BigEndian.Uint64(sum[:8])
}

// splitmix64 is the SplitMix64 mixing function.
func splitmix64(x uint64) uint64 {
	x += 0x9E3779B97F4A7C15
	x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9
	x = (x ^ (x >> 27)) * 0x94D049BB133111EB
	return x ^ (x >> 31)
}

// perSeriesOffset returns the offset added to the nominal timestamp of step `step`:
// a stable phase in [0, interval-wobble) plus a per-sample wobble in [0, wobble).
// Both stay inside the step's slot, so the timestamps of one series are strictly increasing.
func perSeriesOffset(jit uint64, step int64, interval time.Duration) time.Duration {
	stepMs := uint64(interval / time.Millisecond)
	wobble := uint64(perSeriesWobble / time.Millisecond)
	if stepMs < 2*wobble {
		wobble = max(1, stepMs/2)
	}
	span := stepMs - wobble
	ms := jit%span + splitmix64(jit+uint64(step))%wobble
	return time.Duration(ms) * time.Millisecond
}
