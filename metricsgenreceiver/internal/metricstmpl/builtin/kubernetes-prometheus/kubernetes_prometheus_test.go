package kubernetesprometheus_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/elastic/metricsgenreceiver/metricsgenreceiver/internal/metricstmpl"
	kubernetesprometheus "github.com/elastic/metricsgenreceiver/metricsgenreceiver/internal/metricstmpl/builtin/kubernetes-prometheus"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"

	"github.com/elastic/metricsgenreceiver/metricsgenreceiver/internal/dp"
)

const (
	k8sBaseSeries  = 1072
	k8sShardSeries = 6440
)

// The base scenario plus N instances of the pods scenario must have exactly the series counts of the
// reference size profiles: N = 1/32/64/128/256 are S/M/L/XL/XXL. The templates are rendered
// once, independently of N, which is what keeps the scenario cheap to scale.
func TestKubernetesPrometheusSeriesCount(t *testing.T) {
	base := renderSeriesCount(t, "builtin/kubernetes-prometheus/base")
	shard := renderSeriesCount(t, "builtin/kubernetes-prometheus/pods")
	require.Equal(t, k8sBaseSeries, base)
	require.Equal(t, k8sShardSeries, shard)

	for scale, want := range map[int]int{1: 7512, 32: 207152, 64: 413232, 128: 825392, 256: 1649712} {
		assert.Equal(t, want, base+scale*shard, "pods scale %d", scale)
	}
}

func renderSeriesCount(t *testing.T, path string) int {
	t.Helper()
	m, err := metricstmpl.RenderMetricsTemplate(path, nil)
	require.NoError(t, err)
	return countSeries(m)
}

func countSeries(m pmetric.Metrics) int {
	n := 0
	dp.ForEachDataPoint(&m, func(_ int, _ pcommon.Resource, _ pcommon.InstrumentationScope, _ pmetric.Metric, _ dp.DataPoint) { n++ })
	return n
}

// At the XXL profile (scale 256) pod 701 of ns-16 collides with an earlier pod of its
// replicaset and has a 6 character suffix upstream. Shard 70 holds pods 700-709 of every namespace.
func TestKubernetesPrometheusShardNamesAtXXL(t *testing.T) {
	res, err := metricstmpl.RenderResource("builtin/kubernetes-prometheus/pods", 70, 256, "2024-01-01T00:00:00Z", nil, nil, 0)
	require.NoError(t, err)
	get := func(k string) string {
		v, ok := res.Attributes().Get("metricsgen.var." + k)
		require.True(t, ok, k)
		return v.Str()
	}
	assert.Equal(t, "ns-16-app-189-5ceb8-860291", get("pod.16.1"))
	assert.Equal(t, "ns-16-app-189-5ceb8", get("rs.16.1"))
	assert.Equal(t, "ns-16-app-189", get("dep.16.1"))
	// Shard 70 owns deployments 140 and 141 of every namespace.
	assert.Equal(t, "ns-3-app-140", get("depd.3.0"))
	assert.Equal(t, "ns-3-app-141", get("depd.3.1"))
	assert.Equal(t, "bench", mustGet(t, res, "cluster"))
}

func mustGet(t *testing.T, res pcommon.Resource, key string) string {
	t.Helper()
	v, ok := res.Attributes().Get(key)
	require.True(t, ok, key)
	return v.Str()
}

// The expected values in testdata/names_*.json were generated once with an independent port of the
// naming loop of the reference timeseries generator (see README.md), not with this package.

type namesSummary map[string]struct {
	Pods       int     `json:"pods"`
	Digest     string  `json:"digest"`
	Collisions [][]any `json:"collisions"`
}

func referenceNames(scale int) (lines []string) {
	const nodes, namespaces, podsPerNS = 10, 20, 10
	perNS := podsPerNS * scale
	deployments := max(1, perNS/5)
	for ns := 0; ns < namespaces; ns++ {
		for p := 0; p < perNS; p++ {
			d := p % deployments
			lines = append(lines, fmt.Sprintf("%d %d %s %s %s node-%d", ns, p,
				kubernetesprometheus.PodName(1729, ns, deployments, p),
				kubernetesprometheus.ReplicaSet(1729, ns, d),
				kubernetesprometheus.Deployment(ns, d),
				(ns*perNS+p)%nodes))
		}
	}
	return lines
}

func TestKubernetesPrometheusNamesMatchReference(t *testing.T) {
	raw, err := os.ReadFile("testdata/names_summary.json")
	require.NoError(t, err)
	var summary namesSummary
	require.NoError(t, json.Unmarshal(raw, &summary))

	for scale, want := range summary {
		t.Run("scale "+scale, func(t *testing.T) {
			var s int
			_, err := fmt.Sscan(scale, &s)
			require.NoError(t, err)
			lines := referenceNames(s)
			require.Len(t, lines, want.Pods)
			sum := sha256.Sum256([]byte(strings.Join(lines, "\n")))
			assert.Equal(t, want.Digest, hex.EncodeToString(sum[:]))
		})
	}
}

// At scale 256 two pods of ns-16 collide on the 5 character suffix and the later one gets a 6
// character suffix. The digest above covers it, this pins the case explicitly.
func TestKubernetesPrometheusPodNameWidensCollidingSuffix(t *testing.T) {
	assert.Equal(t, "ns-16-app-189-5ceb8-860291", kubernetesprometheus.PodName(1729, 16, 512, 701))
}
