package metricsgenreceiver

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver/receivertest"

	"github.com/elastic/metricsgenreceiver/metricsgenreceiver/internal/dp"
)

func TestPerSeriesOffsetStaysInsideTheStepSlot(t *testing.T) {
	for _, interval := range []time.Duration{15 * time.Second, 10 * time.Second, 1500 * time.Millisecond, time.Second} {
		for jit := uint64(0); jit < 2000; jit++ {
			for step := int64(0); step < 20; step++ {
				off := perSeriesOffset(jit*0x9E3779B97F4A7C15, step, interval)
				assert.GreaterOrEqual(t, off, time.Duration(0))
				assert.Less(t, off, interval, "interval %s", interval)
			}
		}
	}
}

func TestSeriesJitterSeedIsOrderIndependentAndLabelSensitive(t *testing.T) {
	res := pcommon.NewMap()
	res.PutStr("job", "kubelet")
	a := pcommon.NewMap()
	a.PutStr("pod", "p1")
	a.PutStr("namespace", "ns")
	b := pcommon.NewMap()
	b.PutStr("namespace", "ns")
	b.PutStr("pod", "p1")
	assert.Equal(t, seriesJitterSeed(1729, "m", res, a), seriesJitterSeed(1729, "m", res, b))
	b.PutStr("pod", "p2")
	assert.NotEqual(t, seriesJitterSeed(1729, "m", res, a), seriesJitterSeed(1729, "m", res, b))
	assert.NotEqual(t, seriesJitterSeed(1729, "m", res, a), seriesJitterSeed(1729, "n", res, a))
}

func TestTimestampJitterConfigValidation(t *testing.T) {
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	cfg.Interval = 15 * time.Second
	cfg.EndTime = cfg.StartTime.Add(time.Hour)
	cfg.TimestampJitter = "bogus"
	assert.Error(t, cfg.Validate())
	cfg.TimestampJitter = timestampJitterPerSeries
	cfg.IntervalJitterStdDev = time.Millisecond
	assert.Error(t, cfg.Validate())
	cfg.IntervalJitterStdDev = 0
	assert.NoError(t, cfg.Validate())
}

// In real time the generator emits one batch per interval, paced to the wall clock, and the per-series offset
// moves each timestamp inside its interval. This pins that the two work together: the run is paced, and every
// series still has one timestamp per interval, inside that interval's slot, strictly increasing.
func TestPerSeriesJitterInRealTime(t *testing.T) {
	const intervals = 3
	interval := time.Second
	start := time.Now().Truncate(interval)

	cfg := testdataConfigYamlAsMap()
	cfg.StartTime, cfg.EndTime, cfg.Interval = start, start.Add(intervals*interval), interval
	cfg.RealTime, cfg.TimestampJitter = true, timestampJitterPerSeries
	require.NoError(t, cfg.Validate())

	sink := new(consumertest.MetricsSink)
	rcv, err := NewFactory().CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, sink)
	require.NoError(t, err)
	began := time.Now()
	require.NoError(t, rcv.Start(context.Background(), nil))
	t.Cleanup(func() { _ = rcv.Shutdown(context.Background()) })

	collect := func() map[string][]time.Time {
		out := map[string][]time.Time{}
		for _, batch := range sink.AllMetrics() {
			dp.ForEachDataPoint(&batch, func(_ int, res pcommon.Resource, _ pcommon.InstrumentationScope, m pmetric.Metric, d dp.DataPoint) {
				id := seriesIdentity(res, m.Name(), d.Attributes())
				out[id] = append(out[id], d.Timestamp().AsTime())
			})
		}
		return out
	}
	complete := func(series map[string][]time.Time) bool {
		for _, ts := range series {
			if len(ts) < intervals {
				return false
			}
		}
		return len(series) > 0
	}
	require.Eventually(t, func() bool { return complete(collect()) }, 10*time.Second, 10*time.Millisecond)
	// The first interval is emitted at once, the other two are paced.
	assert.GreaterOrEqual(t, time.Since(began), (intervals-1)*interval-100*time.Millisecond, "the run is paced to the wall clock")

	timestamps := collect()
	require.NotEmpty(t, timestamps)
	offsets := map[time.Duration]struct{}{}
	for id, ts := range timestamps {
		require.Len(t, ts, intervals, "one sample per interval for %s", id)
		for i, got := range ts {
			slot := start.Add(time.Duration(i) * interval)
			assert.False(t, got.Before(slot), "%s: sample %d is before its slot", id, i)
			assert.True(t, got.Before(slot.Add(interval)), "%s: sample %d is after its slot", id, i)
			if i > 0 {
				assert.True(t, got.After(ts[i-1]), "%s: timestamps must increase", id)
			}
		}
		offsets[ts[0].Sub(start)] = struct{}{}
	}
	assert.Greater(t, len(offsets), 1, "the series do not share one phase")
}
