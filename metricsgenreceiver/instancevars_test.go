package metricsgenreceiver

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/receiver/receivertest"
)

const instanceVarsTemplate = `
resourceMetrics:
  - resource:
      attributes:
        - { key: job, value: { stringValue: "app" } }
        - { key: cluster, value: { stringValue: "bench" } }
    scopeMetrics:
      - metrics:
          - name: app_requests
            gauge:
              dataPoints:
                - { attributes: [ { key: pod, value: { stringValue: "${pod.0}" } }, { key: ns, value: { stringValue: "ns-0" } } ], timeUnixNano: "1000000", asInt: "1" }
                - { attributes: [ { key: pod, value: { stringValue: "${pod.1}" } }, { key: owner, value: { stringValue: "${owner}" } } ], timeUnixNano: "1000000", asInt: "1" }
                - { attributes: [ { key: pod, value: { stringValue: "${pod.0}" } }, { key: ns, value: { stringValue: "ns-1" } } ], timeUnixNano: "1000000", asInt: "1" }
`

func writeInstanceVarsScenario(t *testing.T, resourceAttributes string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "scenario")
	require.NoError(t, os.WriteFile(path+".yaml", []byte(instanceVarsTemplate), 0o600))
	require.NoError(t, os.WriteFile(path+"-resource-attributes.yaml", []byte(resourceAttributes), 0o600))
	return path
}

func TestInstanceVariablesAreResolvedPerInstance(t *testing.T) {
	path := writeInstanceVarsScenario(t, `
resourceMetrics:
  - resource:
      attributes:
        - { key: cluster, value: { stringValue: "bench" } }
        - { key: metricsgen.var.pod.0, value: { stringValue: "pod-0-of-{{.InstanceID}}" } }
        - { key: metricsgen.var.pod.1, value: { stringValue: "pod-1-of-{{.InstanceID}}" } }
        - { key: metricsgen.var.owner, value: { stringValue: "owner-{{.InstanceID}}" } }
`)
	sink := new(consumertest.MetricsSink)
	cfg := testdataConfigYamlAsMap()
	cfg.Scenarios[0].Path = path
	cfg.Scenarios[0].Scale = 3
	rcv, err := NewFactory().CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, sink)
	require.NoError(t, err)
	require.NoError(t, rcv.Start(context.Background(), nil))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.Equal(c, 3*3*2, sink.DataPointCount())
	}, 2*time.Second, time.Millisecond)
	require.NoError(t, rcv.Shutdown(context.Background()))

	for i, m := range sink.AllMetrics()[:3] {
		rm := m.ResourceMetrics().At(0)
		rm.Resource().Attributes().Range(func(k string, _ pcommon.Value) bool {
			assert.NotContains(t, k, instanceVarAttrPrefix, "variable attributes must not be emitted")
			return true
		})
		dps := rm.ScopeMetrics().At(0).Metrics().At(0).Gauge().DataPoints()
		get := func(dp pmetric.NumberDataPoint, key string) string {
			v, ok := dp.Attributes().Get(key)
			require.True(t, ok, key)
			return v.Str()
		}
		id := string(rune('0' + i))
		assert.Equal(t, "pod-0-of-"+id, get(dps.At(0), "pod"))
		assert.Equal(t, "ns-0", get(dps.At(0), "ns"), "plain attributes are untouched")
		assert.Equal(t, "pod-1-of-"+id, get(dps.At(1), "pod"))
		assert.Equal(t, "owner-"+id, get(dps.At(1), "owner"))
		assert.Equal(t, "pod-0-of-"+id, get(dps.At(2), "pod"), "a variable can be used by several data points")
		assert.Equal(t, "ns-1", get(dps.At(2), "ns"))
	}
}

func TestInstanceVariablesMissingFromResourceAttributesFailFast(t *testing.T) {
	path := writeInstanceVarsScenario(t, `
resourceMetrics:
  - resource:
      attributes:
        - { key: cluster, value: { stringValue: "bench" } }
        - { key: metricsgen.var.pod.0, value: { stringValue: "pod-0" } }
`)
	cfg := testdataConfigYamlAsMap()
	cfg.Scenarios[0].Path = path
	_, err := NewFactory().CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, new(consumertest.MetricsSink))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "metricsgen.var.")
}

func TestTemplateWithoutInstanceVariablesHasNoPlan(t *testing.T) {
	m := pmetric.NewMetrics()
	plan, err := planInstanceVars(&m)
	require.NoError(t, err)
	assert.Nil(t, plan)
}

const instanceValuesTemplate = `
resourceMetrics:
  - resource:
      attributes:
        - { key: cluster, value: { stringValue: "bench" } }
    scopeMetrics:
      - metrics:
          - name: app_limit
            metadata: [ { key: metricsgen.hint.class, value: { stringValue: constant } } ]
            gauge:
              dataPoints:
                - { attributes: [ { key: pod, value: { stringValue: "p" } }, { key: metricsgen.value, value: { stringValue: "${limit}" } } ], timeUnixNano: "1000000", asDouble: 1.0 }
          - name: app_requests_total
            metadata: [ { key: metricsgen.hint.class, value: { stringValue: linear } } ]
            sum:
              aggregationTemporality: 2
              isMonotonic: true
              dataPoints:
                - { attributes: [ { key: pod, value: { stringValue: "p" } }, { key: metricsgen.value, value: { stringValue: "${slope}" } } ], startTimeUnixNano: "1000000", timeUnixNano: "1000000", asDouble: 1.0 }
                - { attributes: [ { key: pod, value: { stringValue: "q" } } ], startTimeUnixNano: "1000000", timeUnixNano: "1000000", asDouble: 0.25 }
`

func writeInstanceValuesScenario(t *testing.T, resourceAttributes string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "scenario")
	require.NoError(t, os.WriteFile(path+".yaml", []byte(instanceValuesTemplate), 0o600))
	require.NoError(t, os.WriteFile(path+"-resource-attributes.yaml", []byte(resourceAttributes), 0o600))
	return path
}

// metricsgen.value sets the value of a data point per instance. With the constant class it is
// emitted as it is, with the linear class it is the slope: slope * seconds since the start.
func TestInstanceValuesAndLinearCounters(t *testing.T) {
	path := writeInstanceValuesScenario(t, `
resourceMetrics:
  - resource:
      attributes:
        - { key: cluster, value: { stringValue: "bench" } }
        - { key: metricsgen.var.limit, value: { stringValue: "{{.InstanceID}}.5" } }
        - { key: metricsgen.var.slope, value: { stringValue: "0.{{.InstanceID}}7" } }
`)
	start := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	cfg.StartTime, cfg.EndTime, cfg.Interval = start, start.Add(4*15*time.Second), 15*time.Second
	cfg.Scenarios = []ScenarioCfg{{Path: path, Scale: 2}}
	sink := new(consumertest.MetricsSink)
	rcv, err := NewFactory().CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, sink)
	require.NoError(t, err)
	require.NoError(t, rcv.Start(context.Background(), nil))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.Equal(c, 4*2*3, sink.DataPointCount())
	}, 2*time.Second, time.Millisecond)
	require.NoError(t, rcv.Shutdown(context.Background()))

	batches := sink.AllMetrics()
	require.Len(t, batches, 8)
	for tick := 0; tick < 4; tick++ {
		for inst := 0; inst < 2; inst++ {
			ms := batches[tick*2+inst].ResourceMetrics().At(0).ScopeMetrics().At(0).Metrics()
			limit := ms.At(0).Gauge().DataPoints().At(0)
			assert.Equal(t, float64(inst)+0.5, limit.DoubleValue())
			_, has := limit.Attributes().Get(instanceValueAttr)
			assert.False(t, has, "the value attribute must not be emitted")
			counters := ms.At(1).Sum().DataPoints()
			elapsed := float64(tick * 15)
			slope := []float64{0.07, 0.17}[inst]
			assert.Equal(t, slope*elapsed, counters.At(0).DoubleValue(), "instance %d tick %d", inst, tick)
			assert.Equal(t, 0.25*elapsed, counters.At(1).DoubleValue(), "a linear counter without a value reference uses the template slope")
		}
	}
}

func TestInstanceValueThatIsNotANumberFailsFast(t *testing.T) {
	path := writeInstanceValuesScenario(t, `
resourceMetrics:
  - resource:
      attributes:
        - { key: cluster, value: { stringValue: "bench" } }
        - { key: metricsgen.var.limit, value: { stringValue: "many" } }
        - { key: metricsgen.var.slope, value: { stringValue: "1" } }
`)
	cfg := testdataConfigYamlAsMap()
	cfg.Scenarios[0].Path = path
	_, err := NewFactory().CreateMetrics(context.Background(), receivertest.NewNopSettings(typ), cfg, new(consumertest.MetricsSink))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "limit is not a number")
}
