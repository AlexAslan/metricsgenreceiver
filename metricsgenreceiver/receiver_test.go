package metricsgenreceiver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/elastic/metricsgenreceiver/metricsgenreceiver/internal/dp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver/receivertest"
)

func TestReceiver(t *testing.T) {
	tests := []struct {
		name            string
		path            string
		dataPoints      int
		resourceMetrics int
		customizer      func(cfg *Config)
	}{
		{
			name:            "metricstemplate",
			path:            "testdata/metricstemplate",
			dataPoints:      3,
			resourceMetrics: 1,
		},
		{
			name:            "metricstemplate concurrency 1",
			path:            "testdata/metricstemplate",
			dataPoints:      3,
			resourceMetrics: 1,
			customizer:      func(cfg *Config) { cfg.Scenarios[0].Concurrency = 1 },
		},
		{
			name:            "metricstemplate concurrency 2",
			path:            "testdata/metricstemplate",
			dataPoints:      3,
			resourceMetrics: 1,
			customizer:      func(cfg *Config) { cfg.Scenarios[0].Concurrency = 2 },
		},
		{
			name:            "metricstemplate jitter",
			path:            "testdata/metricstemplate",
			dataPoints:      3,
			resourceMetrics: 1,
			customizer:      func(cfg *Config) { cfg.IntervalJitterStdDev = 5 * time.Millisecond },
		},
		{
			name:            "hostmetrics",
			path:            "builtin/hostmetrics",
			dataPoints:      170,
			resourceMetrics: 7,
		},
		{
			name:            "kubeletstats-node",
			path:            "builtin/kubeletstats-node",
			dataPoints:      17,
			resourceMetrics: 1,
		},
		{
			name:            "kubeletstats-pod",
			path:            "builtin/kubeletstats-pod",
			dataPoints:      34,
			resourceMetrics: 3,
		},
		{
			name:            "tsbs-devops",
			path:            "builtin/tsbs-devops",
			dataPoints:      101,
			resourceMetrics: 9,
		},
		{
			name:            "elasticapm-service-metrics",
			path:            "builtin/elasticapm-service-metrics",
			dataPoints:      4,
			resourceMetrics: 1,
		},
		{
			name:            "elasticapm-span-destination-metrics",
			path:            "builtin/elasticapm-span-destination-metrics",
			dataPoints:      20,
			resourceMetrics: 1,
			customizer: func(cfg *Config) {
				cfg.Scenarios[0].TemplateVars = map[string]any{
					"destinations": 10,
				}
			},
		},
		{
			name:            "elasticapm-transaction-metrics",
			path:            "builtin/elasticapm-transaction-metrics",
			dataPoints:      40,
			resourceMetrics: 1,
			customizer: func(cfg *Config) {
				cfg.Scenarios[0].TemplateVars = map[string]any{
					"services":     2,
					"transactions": 10,
				}
			},
		},
		{
			name:            "simple",
			path:            "builtin/simple",
			dataPoints:      3,
			resourceMetrics: 1,
			customizer: func(cfg *Config) {
				cfg.Scenarios[0].TemplateVars = map[string]any{
					"gauge_pct": 1,
					"gauge_int": 1,
					"counter":   1,
				}
			},
		},
		{
			name:            "node_exporter",
			path:            "builtin/node_exporter",
			dataPoints:      535,
			resourceMetrics: 7,
		},
		{
			name:       "kubernetes-prometheus-base",
			path:       "builtin/kubernetes-prometheus/base",
			dataPoints: 1072,
			// kubelet and node-exporter per node, plus kube-state-metrics and the recording rules.
			resourceMetrics: 22,
		},
		{
			name:       "kubernetes-prometheus-pods",
			path:       "builtin/kubernetes-prometheus/pods",
			dataPoints: 6440,
			// cadvisor per node, plus kube-state-metrics and the recording rules.
			resourceMetrics: 12,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			sink := new(consumertest.MetricsSink)

			factory := NewFactory()
			cfg := testdataConfigYamlAsMap()
			cfg.Scenarios[0].Path = test.path
			if test.customizer != nil {
				test.customizer(cfg)
			}
			rcv, err := factory.CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, sink)
			require.NoError(t, err)
			err = rcv.Start(context.Background(), nil)
			require.NoError(t, err)

			require.EventuallyWithT(t, func(c *assert.CollectT) {
				require.Equal(c, test.dataPoints*
					2* // 2 intervals
					cfg.Scenarios[0].Scale, sink.DataPointCount())
			}, 2*time.Second, time.Millisecond)
			require.NoError(t, rcv.Shutdown(context.Background()))

			allMetrics := sink.AllMetrics()
			require.NotEmpty(t, allMetrics)

			require.Equal(t, 2*cfg.Scenarios[0].Scale, len(allMetrics))

			if cfg.Scenarios[0].Concurrency <= 1 {
				verifyMetrics(t, 0, cfg, allMetrics, cfg.StartTime)
				verifyMetrics(t, cfg.Scenarios[0].Scale, cfg, allMetrics, cfg.StartTime.Add(cfg.Interval))
			}
		})
	}
}

func TestReceiverExcludeHostIPMAC(t *testing.T) {
	tests := []struct {
		name         string
		templateVars map[string]any
		wantIPMAC    bool
	}{
		{
			name:         "default includes host.ip and host.mac",
			templateVars: nil,
			wantIPMAC:    true,
		},
		{
			name:         "exclude_host_ip_mac true excludes host.ip and host.mac",
			templateVars: map[string]any{"exclude_host_ip_mac": true},
			wantIPMAC:    false,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			sink := new(consumertest.MetricsSink)

			factory := NewFactory()
			cfg := testdataConfigYamlAsMap()
			cfg.Scenarios[0].Path = "builtin/hostmetrics"
			cfg.Scenarios[0].TemplateVars = test.templateVars
			rcv, err := factory.CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, sink)
			require.NoError(t, err)
			require.NoError(t, rcv.Start(context.Background(), nil))

			require.EventuallyWithT(t, func(c *assert.CollectT) {
				require.Greater(c, sink.DataPointCount(), 0)
			}, 2*time.Second, time.Millisecond)
			require.NoError(t, rcv.Shutdown(context.Background()))

			allMetrics := sink.AllMetrics()
			require.NotEmpty(t, allMetrics)

			wantIPMACAssertion := assert.False
			if test.wantIPMAC {
				wantIPMACAssertion = assert.True
			}

			for _, md := range allMetrics {
				for i := 0; i < md.ResourceMetrics().Len(); i++ {
					attrs := md.ResourceMetrics().At(i).Resource().Attributes()

					_, hasName := attrs.Get("host.name")
					assert.True(t, hasName, "host.name must always be present")

					_, hasIP := attrs.Get("host.ip")
					_, hasMAC := attrs.Get("host.mac")
					wantIPMACAssertion(t, hasIP, "host.ip presence")
					wantIPMACAssertion(t, hasMAC, "host.mac presence")
				}
			}
		})
	}
}

func TestReceiverAppliesGenerationHints(t *testing.T) {
	sink := new(consumertest.MetricsSink)

	factory := NewFactory()
	cfg := testdataConfigYamlAsMap()
	cfg.Scenarios[0].Path = "testdata/generation-hints-template"
	cfg.Scenarios[0].Scale = 2

	rcv, err := factory.CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, sink)
	require.NoError(t, err)
	err = rcv.Start(context.Background(), nil)
	require.NoError(t, err)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.Equal(c, 7*2*cfg.Scenarios[0].Scale, sink.DataPointCount())
	}, 2*time.Second, time.Millisecond)
	require.NoError(t, rcv.Shutdown(context.Background()))

	allMetrics := sink.AllMetrics()
	require.Len(t, allMetrics, 4)

	firstIntervalHost0 := allMetrics[0]
	firstIntervalHost1 := allMetrics[1]
	secondIntervalHost0 := allMetrics[2]
	secondIntervalHost1 := allMetrics[3]

	// constant: identical across hosts and intervals.
	assert.Equal(t, metricIntValue(t, firstIntervalHost0, "test.constant"), metricIntValue(t, secondIntervalHost0, "test.constant"))
	assert.Equal(t, metricIntValue(t, firstIntervalHost0, "test.constant"), metricIntValue(t, firstIntervalHost1, "test.constant"))

	// clock: identical across hosts, advances by the collection interval.
	assert.Equal(t, metricDoubleValue(t, firstIntervalHost0, "test.clock"), metricDoubleValue(t, firstIntervalHost1, "test.clock"))
	assert.Equal(t, metricDoubleValue(t, secondIntervalHost0, "test.clock"), metricDoubleValue(t, secondIntervalHost1, "test.clock"))
	assert.Equal(t, 30.0, metricDoubleValue(t, secondIntervalHost0, "test.clock")-metricDoubleValue(t, firstIntervalHost0, "test.clock"))

	// stable_binary: identical across hosts and intervals, normalized to 0 or 1.
	assert.Equal(t, int64(1), metricIntValue(t, firstIntervalHost0, "test.stable_binary"))
	assert.Equal(t, int64(1), metricIntValue(t, firstIntervalHost1, "test.stable_binary"))
	assert.Equal(t, int64(1), metricIntValue(t, secondIntervalHost0, "test.stable_binary"))
	assert.Equal(t, int64(1), metricIntValue(t, secondIntervalHost1, "test.stable_binary"))

	// current_count: varies per instance via a stable integer offset.
	firstCountHost0 := metricIntValue(t, firstIntervalHost0, "test.current_count")
	firstCountHost1 := metricIntValue(t, firstIntervalHost1, "test.current_count")
	secondCountHost0 := metricIntValue(t, secondIntervalHost0, "test.current_count")
	secondCountHost1 := metricIntValue(t, secondIntervalHost1, "test.current_count")
	assert.NotEqual(t, firstCountHost0, firstCountHost1)
	assert.NotEqual(t, secondCountHost0, secondCountHost1)
	assert.GreaterOrEqual(t, firstCountHost0, int64(0))
	assert.GreaterOrEqual(t, firstCountHost1, int64(0))

	// slow_gauge.utilization: varies per instance via a stable multiplier, stays within [0, 1].
	firstSlowGaugeHost0 := metricDoubleValue(t, firstIntervalHost0, "test.slow_gauge.utilization")
	firstSlowGaugeHost1 := metricDoubleValue(t, firstIntervalHost1, "test.slow_gauge.utilization")
	assert.NotEqual(t, firstSlowGaugeHost0, firstSlowGaugeHost1)
	for _, v := range []float64{
		firstSlowGaugeHost0,
		firstSlowGaugeHost1,
		metricDoubleValue(t, secondIntervalHost0, "test.slow_gauge.utilization"),
		metricDoubleValue(t, secondIntervalHost1, "test.slow_gauge.utilization"),
	} {
		assert.GreaterOrEqual(t, v, 0.0)
		assert.LessOrEqual(t, v, 1.0)
	}

	// steady_counter: varies per instance, grows monotonically per instance, and preserves relative ordering across intervals.
	firstCounterHost0 := metricDoubleValue(t, firstIntervalHost0, "test.steady_counter")
	firstCounterHost1 := metricDoubleValue(t, firstIntervalHost1, "test.steady_counter")
	secondCounterHost0 := metricDoubleValue(t, secondIntervalHost0, "test.steady_counter")
	secondCounterHost1 := metricDoubleValue(t, secondIntervalHost1, "test.steady_counter")
	assert.NotEqual(t, firstCounterHost0, firstCounterHost1)
	assert.Greater(t, secondCounterHost0, firstCounterHost0)
	assert.Greater(t, secondCounterHost1, firstCounterHost1)
	assert.True(t,
		(firstCounterHost0 < firstCounterHost1) == (secondCounterHost0 < secondCounterHost1),
		"relative ordering between instances should stay stable across intervals")

	// unhinted gauge: still receives per-instance variation via the default strategy.
	firstUnhintedHost0 := metricDoubleValue(t, firstIntervalHost0, "test.unhinted")
	firstUnhintedHost1 := metricDoubleValue(t, firstIntervalHost1, "test.unhinted")
	assert.NotEqual(t, firstUnhintedHost0, firstUnhintedHost1)
}

func verifyMetrics(t *testing.T, offset int, cfg *Config, allMetrics []pmetric.Metrics, timestamp time.Time) {
	for i := offset; i < cfg.Scenarios[0].Scale+offset; i++ {
		dp.ForEachDataPoint(&allMetrics[i], func(_ int, r pcommon.Resource, s pcommon.InstrumentationScope, m pmetric.Metric, dp dp.DataPoint) {
			r.Attributes().Range(func(k string, v pcommon.Value) bool {
				require.NotEmpty(t, k)
				require.NotEmpty(t, v)
				return true
			})
			require.Equal(t, cfg.StartTime, dp.StartTimestamp().AsTime())
			require.WithinRange(t, dp.Timestamp().AsTime(), timestamp, timestamp.Add(cfg.IntervalJitterStdDev*5))
		})
	}
}

func TestHistogramRandomization(t *testing.T) {
	tests := []struct {
		name                              string
		exponentialHistogramsTemplatePath string
		histogramOverride                 string
		expectedHistogramType             pmetric.MetricType
		expectedExponentialHistogramType  pmetric.MetricType
		verifyHistogramFunc               func(t *testing.T, m pmetric.Metric)
		verifyExponentialHistogramFunc    func(t *testing.T, m pmetric.Metric)
	}{
		{
			name:                              "default behavior - no override",
			exponentialHistogramsTemplatePath: "",
			histogramOverride:                 "",
			expectedHistogramType:             pmetric.MetricTypeHistogram,
			expectedExponentialHistogramType:  pmetric.MetricTypeExponentialHistogram,
			verifyHistogramFunc: func(t *testing.T, m pmetric.Metric) {
				// Verify histogram has randomized values
				dp := m.Histogram().DataPoints().At(0)
				assert.Greater(t, dp.Count(), uint64(0), "histogram should have count > 0")
				assert.Greater(t, dp.BucketCounts().Len(), 0, "histogram should have buckets")
			},
			verifyExponentialHistogramFunc: func(t *testing.T, m pmetric.Metric) {
				// Verify exponential histogram uses low-frequency template (default)
				dp := m.ExponentialHistogram().DataPoints().At(0)
				assert.Greater(t, dp.Count(), uint64(0), "exponential histogram should have count > 0")
				assert.Less(t, dp.Count(), uint64(30), "low-frequency template should generate count < 30")
				assert.NotEqual(t, int32(0), dp.Scale(), "exponential histogram should have a scale")
				assert.Equal(t, pmetric.AggregationTemporalityDelta, m.ExponentialHistogram().AggregationTemporality(), "should use delta temporality")
			},
		},
		{
			name:                              "force exponential histograms - low frequency",
			exponentialHistogramsTemplatePath: "",
			histogramOverride:                 "exponential",
			expectedHistogramType:             pmetric.MetricTypeExponentialHistogram,
			expectedExponentialHistogramType:  pmetric.MetricTypeExponentialHistogram,
			verifyHistogramFunc: func(t *testing.T, m pmetric.Metric) {
				// Verify that the original histogram was converted to exponential using low-frequency template
				dp := m.ExponentialHistogram().DataPoints().At(0)
				assert.Greater(t, dp.Count(), uint64(0), "converted histogram should have count > 0")
				assert.Less(t, dp.Count(), uint64(30), "low-frequency template should generate count < 30")
				assert.NotEqual(t, int32(0), dp.Scale(), "converted histogram should have a scale")
				assert.Equal(t, pmetric.AggregationTemporalityDelta, m.ExponentialHistogram().AggregationTemporality(), "should use delta temporality")
			},
			verifyExponentialHistogramFunc: func(t *testing.T, m pmetric.Metric) {
				// Verify exponential histogram has randomized values from low-frequency template
				dp := m.ExponentialHistogram().DataPoints().At(0)
				assert.Greater(t, dp.Count(), uint64(0), "exponential histogram should have count > 0")
				assert.Less(t, dp.Count(), uint64(30), "low-frequency template should generate count < 30")
				assert.Equal(t, pmetric.AggregationTemporalityDelta, m.ExponentialHistogram().AggregationTemporality(), "should use delta temporality")
			},
		},
		{
			name:                              "force exponential histograms - high frequency",
			exponentialHistogramsTemplatePath: "builtin/exponential-histograms-high-frequency.ndjson",
			histogramOverride:                 "exponential",
			expectedHistogramType:             pmetric.MetricTypeExponentialHistogram,
			expectedExponentialHistogramType:  pmetric.MetricTypeExponentialHistogram,
			verifyHistogramFunc: func(t *testing.T, m pmetric.Metric) {
				// Verify that the original histogram was converted to exponential using high-frequency template
				dp := m.ExponentialHistogram().DataPoints().At(0)
				assert.Greater(t, dp.Count(), uint64(200), "high-frequency template should generate count > 200")
				assert.NotEqual(t, int32(0), dp.Scale(), "converted histogram should have a scale")
				assert.Equal(t, pmetric.AggregationTemporalityDelta, m.ExponentialHistogram().AggregationTemporality(), "should use delta temporality")
			},
			verifyExponentialHistogramFunc: func(t *testing.T, m pmetric.Metric) {
				// Verify exponential histogram has randomized values from high-frequency template
				dp := m.ExponentialHistogram().DataPoints().At(0)
				assert.Greater(t, dp.Count(), uint64(200), "high-frequency template should generate count > 200")
				assert.Equal(t, pmetric.AggregationTemporalityDelta, m.ExponentialHistogram().AggregationTemporality(), "should use delta temporality")
			},
		},
		{
			name:                              "custom exponential histogram template without override",
			exponentialHistogramsTemplatePath: "builtin/exponential-histograms-high-frequency.ndjson",
			histogramOverride:                 "",
			expectedHistogramType:             pmetric.MetricTypeHistogram,
			expectedExponentialHistogramType:  pmetric.MetricTypeExponentialHistogram,
			verifyHistogramFunc: func(t *testing.T, m pmetric.Metric) {
				// Histogram should remain as histogram with distribution applied
				dp := m.Histogram().DataPoints().At(0)
				assert.Greater(t, dp.Count(), uint64(0), "histogram should have count > 0")
			},
			verifyExponentialHistogramFunc: func(t *testing.T, m pmetric.Metric) {
				// Exponential histogram should use the high-frequency template
				dp := m.ExponentialHistogram().DataPoints().At(0)
				assert.Greater(t, dp.Count(), uint64(200), "high-frequency template should generate count > 200")
				assert.Equal(t, pmetric.AggregationTemporalityDelta, m.ExponentialHistogram().AggregationTemporality(), "should use delta temporality")
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			sink := new(consumertest.MetricsSink)

			factory := NewFactory()
			startTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
			cfg := &Config{
				StartTime: startTime,
				EndTime:   startTime.Add(30 * time.Second),
				Interval:  30 * time.Second,
				Seed:      42,
				Scenarios: []ScenarioCfg{
					{
						Path:        "testdata/histogram-template",
						Scale:       10,
						Concurrency: 1,
					},
				},
			}
			if test.exponentialHistogramsTemplatePath != "" {
				cfg.ExponentialHistogramsTemplatePath = test.exponentialHistogramsTemplatePath
			}
			if test.histogramOverride != "" {
				cfg.Scenarios[0].HistogramOverride = test.histogramOverride
			}

			rcv, err := factory.CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, sink)
			require.NoError(t, err)
			err = rcv.Start(context.Background(), nil)
			require.NoError(t, err)

			require.EventuallyWithT(t, func(c *assert.CollectT) {
				// 2 metrics (histogram + exponential histogram) * 1 interval * scale
				require.Equal(c, 2*cfg.Scenarios[0].Scale, sink.DataPointCount())
			}, 2*time.Second, time.Millisecond)
			require.NoError(t, rcv.Shutdown(context.Background()))

			allMetrics := sink.AllMetrics()
			require.NotEmpty(t, allMetrics)

			// Verify metrics from the first interval
			firstBatch := allMetrics[0]
			var histogramMetric, exponentialHistogramMetric pmetric.Metric
			dp.ForEachMetric(&firstBatch, func(res pcommon.Resource, is pcommon.InstrumentationScope, m pmetric.Metric) {
				if m.Name() == "test.histogram" {
					histogramMetric = m
				} else if m.Name() == "test.exponential_histogram" {
					exponentialHistogramMetric = m
				}
			})

			require.NotNil(t, histogramMetric, "histogram metric should be present")
			require.NotNil(t, exponentialHistogramMetric, "exponential histogram metric should be present")

			// Verify the histogram metric type matches expectations
			assert.Equal(t, test.expectedHistogramType, histogramMetric.Type(), "histogram metric type should match expected")
			test.verifyHistogramFunc(t, histogramMetric)

			// Verify the exponential histogram metric type matches expectations
			assert.Equal(t, test.expectedExponentialHistogramType, exponentialHistogramMetric.Type(), "exponential histogram metric type should match expected")
			test.verifyExponentialHistogramFunc(t, exponentialHistogramMetric)
		})
	}
}

func TestHistogramRandomizationDiversity(t *testing.T) {
	// Test that histogram values are actually randomized across multiple intervals
	sink := new(consumertest.MetricsSink)

	factory := NewFactory()
	startTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	cfg := &Config{
		StartTime: startTime,
		EndTime:   startTime.Add(60 * time.Second),
		Interval:  30 * time.Second,
		Seed:      999,
		Scenarios: []ScenarioCfg{
			{
				Path:        "testdata/histogram-template",
				Scale:       1,
				Concurrency: 1,
			},
		},
	}

	rcv, err := factory.CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, sink)
	require.NoError(t, err)
	err = rcv.Start(context.Background(), nil)
	require.NoError(t, err)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.Equal(c, 2*2*cfg.Scenarios[0].Scale, sink.DataPointCount())
	}, 2*time.Second, time.Millisecond)
	require.NoError(t, rcv.Shutdown(context.Background()))

	allMetrics := sink.AllMetrics()
	require.Len(t, allMetrics, 2)

	// Collect histogram counts from both intervals
	histogramCounts := make([]uint64, 0)
	exponentialHistogramCounts := make([]uint64, 0)

	for _, metrics := range allMetrics {
		dp.ForEachMetric(&metrics, func(res pcommon.Resource, is pcommon.InstrumentationScope, m pmetric.Metric) {
			if m.Name() == "test.histogram" && m.Type() == pmetric.MetricTypeHistogram {
				dp := m.Histogram().DataPoints().At(0)
				histogramCounts = append(histogramCounts, dp.Count())
			} else if m.Name() == "test.exponential_histogram" && m.Type() == pmetric.MetricTypeExponentialHistogram {
				dp := m.ExponentialHistogram().DataPoints().At(0)
				exponentialHistogramCounts = append(exponentialHistogramCounts, dp.Count())
			}
		})
	}

	// Verify we have values from both intervals
	require.Len(t, histogramCounts, 2, "should have histogram counts from both intervals")
	require.Len(t, exponentialHistogramCounts, 2, "should have exponential histogram counts from both intervals")

	// Verify that at least one metric type has different values (indicating randomization is working)
	// Note: Due to randomness, they could theoretically be the same, but it's very unlikely
	histogramDifferent := histogramCounts[0] != histogramCounts[1]
	exponentialHistogramDifferent := exponentialHistogramCounts[0] != exponentialHistogramCounts[1]

	assert.True(t, histogramDifferent || exponentialHistogramDifferent,
		"at least one histogram type should have different counts between intervals, indicating randomization is working")
}

func TestCumulativeExponentialHistogram(t *testing.T) {
	sink := new(consumertest.MetricsSink)

	factory := NewFactory()
	startTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	cfg := &Config{
		StartTime: startTime,
		EndTime:   startTime.Add(5 * 30 * time.Second),
		Interval:  30 * time.Second,
		Seed:      42,
		Scenarios: []ScenarioCfg{
			{
				Path:                "testdata/histogram-template",
				Scale:               1,
				TemporalityOverride: "cumulative",
			},
		},
	}

	rcv, err := factory.CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, sink)
	require.NoError(t, err)
	err = rcv.Start(context.Background(), nil)
	require.NoError(t, err)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.Equal(c, 2*5*cfg.Scenarios[0].Scale, sink.DataPointCount())
	}, 5*time.Second, time.Millisecond)
	require.NoError(t, rcv.Shutdown(context.Background()))

	allMetrics := sink.AllMetrics()

	var prevCount uint64
	for i, metrics := range allMetrics {
		dp.ForEachMetric(&metrics, func(res pcommon.Resource, is pcommon.InstrumentationScope, m pmetric.Metric) {
			if m.Name() != "test.exponential_histogram" {
				return
			}
			require.Equal(t, pmetric.MetricTypeExponentialHistogram, m.Type())
			assert.Equal(t, pmetric.AggregationTemporalityCumulative,
				m.ExponentialHistogram().AggregationTemporality(),
				"should use cumulative temporality")

			expDP := m.ExponentialHistogram().DataPoints().At(0)
			assert.Greater(t, expDP.Count(), uint64(0), "count should be > 0 at interval %d", i)
			assert.GreaterOrEqual(t, expDP.Count(), prevCount,
				"cumulative count should grow monotonically at interval %d (prev=%d, cur=%d)", i, prevCount, expDP.Count())
			prevCount = expDP.Count()
		})
	}
	assert.Greater(t, prevCount, uint64(0), "should have observed exponential histogram data points")
}

func TestInstanceIDWithOffset(t *testing.T) {
	type testCase struct {
		name           string
		scale          int
		instanceOffset uint
		expectedIDs    []int
	}

	tests := []testCase{
		{
			name:           "scale=3, no-offset",
			scale:          3,
			instanceOffset: 0,
			expectedIDs:    []int{0, 1, 2},
		},
		{
			name:           "scale=3, offset-1000",
			scale:          3,
			instanceOffset: 1000,
			expectedIDs:    []int{1000, 1001, 1002},
		},
		{
			name:           "scale=2, large-offset",
			scale:          2,
			instanceOffset: 9999,
			expectedIDs:    []int{9999, 10000},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sink := new(consumertest.MetricsSink)
			factory := NewFactory()
			cfg := testdataConfigYamlAsMap()
			cfg.Scenarios[0].Path = "builtin/simple"
			cfg.Scenarios[0].Scale = tc.scale
			cfg.InstanceOffset = tc.instanceOffset
			cfg.Scenarios[0].TemplateVars = map[string]any{"gauge_pct": 1, "gauge_int": 0, "counter": 0}

			rcv, err := factory.CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, sink)
			require.NoError(t, err)
			err = rcv.Start(context.Background(), nil)
			require.NoError(t, err)

			require.EventuallyWithT(t, func(c *assert.CollectT) {
				require.Greater(c, sink.DataPointCount(), 0)
			}, 2*time.Second, time.Millisecond)
			require.NoError(t, rcv.Shutdown(context.Background()))

			hosts := collectHostNames(sink.AllMetrics())
			require.Len(t, hosts, tc.scale)

			ids := make([]int, 0, len(hosts))

			for _, h := range hosts {
				parts := strings.Split(h, "-")
				require.Len(t, parts, 2, "host name should have two parts")

				hostID, errParse := strconv.Atoi(parts[1])
				require.NoError(t, errParse, "host ID should be an integer")

				ids = append(ids, hostID)
			}
			sort.Ints(ids)
			assert.Equal(t, tc.expectedIDs, ids, "instance IDs should match expected range reflecting the offset")
		})
	}
}

// TestRunIndefinitely verifies that a receiver with run_indefinitely set does not exit
// immediately but keeps producing metrics across multiple intervals.
func TestRunIndefinitely(t *testing.T) {
	interval := 100 * time.Millisecond
	sink := new(consumertest.MetricsSink)

	factory := NewFactory()
	cfg := &Config{
		Interval:        interval,
		RealTime:        true,
		RunIndefinitely: true,
		Seed:            42,
		Scenarios:       []ScenarioCfg{{Path: "testdata/metricstemplate", Scale: 1}},
	}

	rcv, err := factory.CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, sink)
	require.NoError(t, err)
	err = rcv.Start(context.Background(), nil)
	require.NoError(t, err)

	// Receiver should keep producing metrics across multiple intervals.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.Greater(c, sink.DataPointCount(), 3)
	}, 2*time.Second, time.Millisecond)

	require.NoError(t, rcv.Shutdown(context.Background()))
}

// TestRealtimeTimestampsTrackWallClock verifies that metric timestamps stay in sync with
// wall clock time in realtime mode. Each batch of metrics should have a timestamp close
// to the wall clock time at which it was produced.
func TestRealtimeTimestampsTrackWallClock(t *testing.T) {
	const (
		interval  = 200 * time.Millisecond
		batches   = 5
		tolerance = interval
	)

	type observation struct {
		wallClock       time.Time
		metricTimestamp time.Time
	}
	var (
		mu  sync.Mutex
		obs []observation
	)

	consumer := &timestampRecordingConsumer{
		onConsume: func(md pmetric.Metrics) {
			wall := time.Now()
			var metricTs time.Time
			dp.ForEachDataPoint(&md, func(_ int, _ pcommon.Resource, _ pcommon.InstrumentationScope, _ pmetric.Metric, d dp.DataPoint) {
				if metricTs.IsZero() {
					metricTs = d.Timestamp().AsTime()
				}
			})
			mu.Lock()
			obs = append(obs, observation{wallClock: wall, metricTimestamp: metricTs})
			mu.Unlock()
		},
	}

	factory := NewFactory()
	cfg := &Config{
		Interval:        interval,
		RealTime:        true,
		RunIndefinitely: true,
		Seed:            42,
		Scenarios:       []ScenarioCfg{{Path: "testdata/metricstemplate", Scale: 1}},
	}

	rcv, err := factory.CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, consumer)
	require.NoError(t, err)
	require.NoError(t, rcv.Start(context.Background(), nil))

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		mu.Lock()
		defer mu.Unlock()
		require.GreaterOrEqual(c, len(obs), batches)
	}, 5*time.Second, time.Millisecond)

	require.NoError(t, rcv.Shutdown(context.Background()))

	mu.Lock()
	defer mu.Unlock()
	for i, o := range obs[:batches] {
		diff := o.wallClock.Sub(o.metricTimestamp)
		if diff < 0 {
			diff = -diff
		}
		assert.LessOrEqualf(t, diff, tolerance,
			"batch %d: metric timestamp %v is %v away from wall clock %v",
			i, o.metricTimestamp, diff, o.wallClock)
	}
}

type timestampRecordingConsumer struct {
	onConsume func(pmetric.Metrics)
}

func (c *timestampRecordingConsumer) ConsumeMetrics(_ context.Context, md pmetric.Metrics) error {
	c.onConsume(md)
	return nil
}

func (c *timestampRecordingConsumer) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{}
}

// TestRealtimeShutdownCompletesPromptly verifies that Shutdown unblocks the goroutine
// immediately via context cancellation rather than waiting for the next ticker tick.
// Without the select on ctx.Done() the goroutine stays blocked on <-ticker.C for up
// to one full interval after Shutdown is called, causing the receiver to stall.
func TestRealtimeShutdownCompletesPromptly(t *testing.T) {
	interval := 500 * time.Millisecond
	sink := new(consumertest.MetricsSink)

	factory := NewFactory()
	now := time.Now()
	cfg := &Config{
		StartTime: now,
		EndTime:   now.Add(10 * time.Minute),
		Interval:  interval,
		RealTime:  true,
		Seed:      42,
		Scenarios: []ScenarioCfg{{Path: "testdata/metricstemplate", Scale: 1}},
	}

	rcv, err := factory.CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, sink)
	require.NoError(t, err)
	err = rcv.Start(context.Background(), nil)
	require.NoError(t, err)

	// Wait until the first batch is produced; the goroutine is now blocked on ticker.C.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.Greater(c, sink.DataPointCount(), 0)
	}, interval*3, time.Millisecond)

	// Shutdown must complete well within one interval.
	// Without the ctx.Done() select branch, Shutdown blocks until the next tick fires
	// (up to `interval` away), causing a stall when multiple receivers are running.
	shutdownStart := time.Now()
	require.NoError(t, rcv.Shutdown(context.Background()))
	require.Less(t, time.Since(shutdownStart), interval/2,
		"Shutdown stalled - goroutine was not unblocked by context cancellation")
}

func TestSamplesPerSeriesChurnsRoundRobin(t *testing.T) {
	startTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	cfg := &Config{
		StartTime: startTime,
		EndTime:   startTime.Add(5 * time.Second),
		Interval:  time.Second,
		Seed:      42,
		Scenarios: []ScenarioCfg{{
			Path:  "builtin/simple",
			Scale: 3,
			Churn: &ChurnCfg{
				SamplesPerSeries: 3,
			},
			TemplateVars: map[string]any{"gauge_pct": 1, "gauge_int": 0, "counter": 0},
		}},
	}
	rcv, err := newMetricsGenReceiver(cfg, receivertest.NewNopSettings(typ))
	require.NoError(t, err)

	require.Equal(t, []string{"host-0", "host-1", "host-2"}, instanceHostNames(rcv.scenarios[0].instances))

	rcv.applyChurn(startTime)
	require.Equal(t, []string{"host-3", "host-1", "host-2"}, instanceHostNames(rcv.scenarios[0].instances))

	rcv.applyChurn(startTime.Add(time.Second))
	require.Equal(t, []string{"host-3", "host-4", "host-2"}, instanceHostNames(rcv.scenarios[0].instances))

	rcv.applyChurn(startTime.Add(2 * time.Second))
	require.Equal(t, []string{"host-3", "host-4", "host-5"}, instanceHostNames(rcv.scenarios[0].instances))
}

func TestInstanceLifetimeSupportsLessThanOneReplacementPerInterval(t *testing.T) {
	startTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	cfg := &Config{
		StartTime: startTime,
		EndTime:   startTime.Add(5 * time.Second),
		Interval:  time.Second,
		Seed:      42,
		Scenarios: []ScenarioCfg{{
			Path:  "builtin/simple",
			Scale: 4,
			Churn: &ChurnCfg{
				InstanceLifetime: 8 * time.Second,
			},
			TemplateVars: map[string]any{"gauge_pct": 1, "gauge_int": 0, "counter": 0},
		}},
	}
	rcv, err := newMetricsGenReceiver(cfg, receivertest.NewNopSettings(typ))
	require.NoError(t, err)

	rcv.applyChurn(startTime)
	require.Equal(t, []string{"host-0", "host-1", "host-2", "host-3"}, instanceHostNames(rcv.scenarios[0].instances))

	rcv.applyChurn(startTime.Add(time.Second))
	require.Equal(t, []string{"host-4", "host-1", "host-2", "host-3"}, instanceHostNames(rcv.scenarios[0].instances))

	rcv.applyChurn(startTime.Add(2 * time.Second))
	require.Equal(t, []string{"host-4", "host-1", "host-2", "host-3"}, instanceHostNames(rcv.scenarios[0].instances))

	rcv.applyChurn(startTime.Add(3 * time.Second))
	require.Equal(t, []string{"host-4", "host-5", "host-2", "host-3"}, instanceHostNames(rcv.scenarios[0].instances))
}

func instanceHostNames(instances []scenarioInstance) []string {
	hosts := make([]string, 0, len(instances))
	for _, instance := range instances {
		if host, ok := instance.resource.Attributes().Get("host.name"); ok {
			hosts = append(hosts, host.Str())
		}
	}
	return hosts
}

func collectHostNames(allMetrics []pmetric.Metrics) []string {
	hostSet := make(map[string]bool)

	for _, metrics := range allMetrics {
		for i := 0; i < metrics.ResourceMetrics().Len(); i++ {
			rm := metrics.ResourceMetrics().At(i)
			if hostVal, ok := rm.Resource().Attributes().Get("host.name"); ok {
				hostSet[hostVal.Str()] = true
			}
		}
	}

	hosts := make([]string, 0, len(hostSet))

	for host := range hostSet {
		hosts = append(hosts, host)
	}

	sort.Strings(hosts)

	return hosts
}

func metricIntValue(t *testing.T, metrics pmetric.Metrics, metricName string) int64 {
	t.Helper()

	var value int64
	found := false
	dp.ForEachMetric(&metrics, func(res pcommon.Resource, is pcommon.InstrumentationScope, m pmetric.Metric) {
		if m.Name() != metricName || found {
			return
		}
		switch m.Type() {
		case pmetric.MetricTypeGauge:
			value = m.Gauge().DataPoints().At(0).IntValue()
		case pmetric.MetricTypeSum:
			value = m.Sum().DataPoints().At(0).IntValue()
		default:
			t.Fatalf("metric %q is not an int-valued number metric", metricName)
		}
		found = true
	})
	require.True(t, found, "metric %q not found", metricName)
	return value
}

func metricDoubleValue(t *testing.T, metrics pmetric.Metrics, metricName string) float64 {
	t.Helper()

	var value float64
	found := false
	dp.ForEachMetric(&metrics, func(res pcommon.Resource, is pcommon.InstrumentationScope, m pmetric.Metric) {
		if m.Name() != metricName || found {
			return
		}
		switch m.Type() {
		case pmetric.MetricTypeGauge:
			value = m.Gauge().DataPoints().At(0).DoubleValue()
		case pmetric.MetricTypeSum:
			value = m.Sum().DataPoints().At(0).DoubleValue()
		default:
			t.Fatalf("metric %q is not a double-valued number metric", metricName)
		}
		found = true
	})
	require.True(t, found, "metric %q not found", metricName)
	return value
}

// referencePod is a pod of the reference timeseries dataset at scale 2 (20 namespaces x 20 pods),
// as computed by an independent port of the upstream generator.
type referencePod struct {
	ns         int
	p          int
	pod        string
	replicaSet string
	deployment string
	node       string
}

func loadReferenceScale2(t *testing.T) []referencePod {
	t.Helper()
	raw, err := os.ReadFile("internal/metricstmpl/builtin/kubernetes-prometheus/testdata/names_scale2.json")
	require.NoError(t, err)
	var rows [][]any
	require.NoError(t, json.Unmarshal(raw, &rows))
	pods := make([]referencePod, len(rows))
	for i, r := range rows {
		pods[i] = referencePod{int(r[0].(float64)), int(r[1].(float64)), r[2].(string), r[3].(string), r[4].(string), r[5].(string)}
	}
	return pods
}

// seriesIdentity is the metric name, the resource attributes and the data point attributes, sorted.
func seriesIdentity(res pcommon.Resource, name string, attrs pcommon.Map) string {
	flatten := func(m pcommon.Map) string {
		var kv []string
		m.Range(func(k string, v pcommon.Value) bool {
			kv = append(kv, k+"="+v.AsString())
			return true
		})
		sort.Strings(kv)
		return strings.Join(kv, ",")
	}
	return fmt.Sprintf("%s|%s|%s", name, flatten(res.Attributes()), flatten(attrs))
}

// With the base and the pods scenario at scale 2 the receiver must emit the series of the reference
// dataset at scale 2: 1,072 + 2*6,440 unique series, whose pod, replicaset, deployment and node labels
// are exactly the ones of the reference dataset.
func TestKubernetesPrometheusMatchesReferenceLabels(t *testing.T) {
	const scale = 2
	sink := new(consumertest.MetricsSink)
	cfg := testdataConfigYamlAsMap()
	cfg.Scenarios = []ScenarioCfg{
		// The pods scenario takes the cluster size from its own scale, the base needs it for rollup values.
		{Path: "builtin/kubernetes-prometheus/base", Scale: 1, TemplateVars: map[string]any{"pod_scale": scale}},
		{Path: "builtin/kubernetes-prometheus/pods", Scale: scale},
	}
	rcv, err := NewFactory().CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, sink)
	require.NoError(t, err)
	require.NoError(t, rcv.Start(context.Background(), nil))
	const series = 1072 + scale*6440
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.Equal(c, 2*series, sink.DataPointCount())
	}, 10*time.Second, 5*time.Millisecond)
	require.NoError(t, rcv.Shutdown(context.Background()))

	// The first interval: the base instance, then the two shards.
	batches := sink.AllMetrics()[:3]

	identities := map[string]struct{}{}
	var (
		podInfo   = map[[4]string]struct{}{} // namespace, pod, node, created_by_name
		workloads = map[[3]string]struct{}{} // namespace, pod, workload
		cadvisor  = map[[3]string]struct{}{} // namespace, pod, instance
		owners    = map[[3]string]struct{}{} // namespace, replicaset, owner_name
	)
	for _, b := range batches {
		dp.ForEachDataPoint(&b, func(_ int, res pcommon.Resource, _ pcommon.InstrumentationScope, m pmetric.Metric, d dp.DataPoint) {
			attrs := d.Attributes()
			identities[seriesIdentity(res, m.Name(), attrs)] = struct{}{}
			get := func(k string) string {
				v, _ := attrs.Get(k)
				return v.AsString()
			}
			switch m.Name() {
			case "kube_pod_info":
				podInfo[[4]string{get("namespace"), get("pod"), get("node"), get("created_by_name")}] = struct{}{}
			case "namespace_workload_pod:kube_pod_owner:relabel":
				workloads[[3]string{get("namespace"), get("pod"), get("workload")}] = struct{}{}
			case "container_cpu_usage_seconds_total":
				inst, _ := res.Attributes().Get("instance")
				cadvisor[[3]string{get("namespace"), get("pod"), inst.Str()}] = struct{}{}
			case "kube_replicaset_owner":
				owners[[3]string{get("namespace"), get("replicaset"), get("owner_name")}] = struct{}{}
			}
		})
	}
	assert.Len(t, identities, series, "every series of the cluster must be unique")

	wantInfo, wantWorkloads, wantCadvisor, wantOwners := map[[4]string]struct{}{}, map[[3]string]struct{}{}, map[[3]string]struct{}{}, map[[3]string]struct{}{}
	for _, p := range loadReferenceScale2(t) {
		ns := fmt.Sprintf("ns-%d", p.ns)
		wantInfo[[4]string{ns, p.pod, p.node, p.replicaSet}] = struct{}{}
		wantWorkloads[[3]string{ns, p.pod, p.deployment}] = struct{}{}
		wantCadvisor[[3]string{ns, p.pod, p.node + ":10250"}] = struct{}{}
		wantOwners[[3]string{ns, p.replicaSet, p.deployment}] = struct{}{}
	}
	assert.Equal(t, wantInfo, podInfo, "kube_pod_info labels")
	assert.Equal(t, wantWorkloads, workloads, "workload of every pod")
	assert.Equal(t, wantCadvisor, cadvisor, "cAdvisor pods and the node they run on")
	assert.Equal(t, wantOwners, owners, "replicasets and their deployments")
}

// TestKubernetesPrometheusMatchesReferenceSamples compares every sample (timestamp and exact float bits) of
// the base and pods scenarios against the reference time series generator, at scale 2 for 8 intervals.
// The golden digests in testdata/samples_scale2.json were produced by running that generator
// (see the scenario README).
func TestKubernetesPrometheusMatchesReferenceSamples(t *testing.T) {
	const scale, steps = 2, 8
	start := time.Unix(1704067200, 0).UTC()
	cfg := testdataConfigYamlAsMap()
	cfg.StartTime, cfg.EndTime = start, start.Add(steps*15*time.Second)
	cfg.Interval, cfg.Seed, cfg.TimestampJitter = 15*time.Second, 1729, timestampJitterPerSeries
	cfg.RealTime, cfg.IntervalJitterStdDev = false, 0
	cfg.Scenarios = []ScenarioCfg{
		{Path: "builtin/kubernetes-prometheus/base", Scale: 1, TemplateVars: map[string]any{"pod_scale": scale}},
		{Path: "builtin/kubernetes-prometheus/pods", Scale: scale},
	}
	sink := new(consumertest.MetricsSink)
	rcv, err := NewFactory().CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, sink)
	require.NoError(t, err)
	require.NoError(t, rcv.Start(context.Background(), nil))
	const want = steps * (1072 + scale*6440)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.Equal(c, want, sink.DataPointCount())
	}, 30*time.Second, 10*time.Millisecond)
	require.NoError(t, rcv.Shutdown(context.Background()))

	type sample struct {
		ts   int64
		bits uint64
	}
	series := map[string][]sample{}
	names := map[string]string{}
	for _, b := range sink.AllMetrics() {
		dp.ForEachDataPoint(&b, func(_ int, res pcommon.Resource, _ pcommon.InstrumentationScope, m pmetric.Metric, d dp.DataPoint) {
			labels := map[string]string{"__name__": m.Name()}
			res.Attributes().Range(func(k string, v pcommon.Value) bool { labels[k] = v.AsString(); return true })
			d.Attributes().Range(func(k string, v pcommon.Value) bool { labels[k] = v.AsString(); return true })
			keys := make([]string, 0, len(labels))
			for k := range labels {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			var sb strings.Builder
			for _, k := range keys {
				sb.WriteString(k + "=" + labels[k] + ",")
			}
			n := d.(pmetric.NumberDataPoint)
			v := n.DoubleValue()
			if n.ValueType() == pmetric.NumberDataPointValueTypeInt {
				v = float64(n.IntValue())
			}
			series[sb.String()] = append(series[sb.String()], sample{int64(d.Timestamp()) / 1e6, math.Float64bits(v)})
			names[sb.String()] = m.Name()
		})
	}

	lines := map[string][]string{}
	for key, ss := range series {
		sort.Slice(ss, func(i, j int) bool { return ss[i].ts < ss[j].ts })
		ts, vs := make([]string, len(ss)), make([]string, len(ss))
		for i, s := range ss {
			ts[i], vs[i] = strconv.FormatInt(s.ts, 10), fmt.Sprintf("%016x", s.bits)
		}
		lines[names[key]] = append(lines[names[key]], key+"|"+strings.Join(ts, ",")+"|"+strings.Join(vs, ","))
	}
	type digest struct {
		Series int    `json:"series"`
		SHA256 string `json:"sha256"`
	}
	got := map[string]digest{}
	for name, ls := range lines {
		sort.Strings(ls)
		sum := sha256.Sum256([]byte(strings.Join(ls, "\n")))
		got[name] = digest{len(ls), hex.EncodeToString(sum[:])}
	}
	raw, err := os.ReadFile("internal/metricstmpl/builtin/kubernetes-prometheus/testdata/samples_scale2.json")
	require.NoError(t, err)
	var wantDigests map[string]digest
	require.NoError(t, json.Unmarshal(raw, &wantDigests))
	assert.Equal(t, wantDigests, got)
}
