package metricsgenreceiver

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/collector/pdata/pcommon"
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
