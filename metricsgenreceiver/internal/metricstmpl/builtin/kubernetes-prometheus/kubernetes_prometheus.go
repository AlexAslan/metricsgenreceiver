// Package kubernetesprometheus names the pods, replicasets and deployments of the
// kubernetes-prometheus scenarios. The scenario templates call it through the template functions
// registered by the metricstmpl package.
package kubernetesprometheus

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math"
	"strconv"
	"strings"
	"text/template"
)

// The helpers in this file name the pods, replicasets and deployments exactly like the upstream timeseries generator the scenarios are modelled on
// (see README.md), so that the scenarios emit the same series identities as it
// does.

// k8sHash mirrors stable_hash: the first 8 bytes of the SHA-256 of the parts, joined with
// 0x1f, read as a big-endian unsigned integer.
func k8sHash(parts ...any) uint64 {
	strs := make([]string, len(parts))
	for i, p := range parts {
		strs[i] = fmt.Sprint(p)
	}
	sum := sha256.Sum256([]byte(strings.Join(strs, "\x1f")))
	return binary.BigEndian.Uint64(sum[:8])
}

// k8sHex mirrors _hex: the first n characters of the unpadded lower-case hex of the hash,
// left-padded with zeros if shorter.
func k8sHex(n int, parts ...any) string {
	s := strconv.FormatUint(k8sHash(parts...), 16)
	if len(s) > n {
		s = s[:n]
	}
	return strings.Repeat("0", n-len(s)) + s
}

func Deployment(ns, d int) string {
	return fmt.Sprintf("ns-%d-app-%d", ns, d)
}

func ReplicaSet(seed any, ns, d int) string {
	return fmt.Sprintf("%s-%s", Deployment(ns, d), k8sHex(5, seed, fmt.Sprintf("ns-%d", ns), "rs", d))
}

// PodName returns the name of pod p of namespace ns when the namespace has the given
// number of deployments. Pod p belongs to deployment p % deployments.
//
// The upstream generator widens the hash suffix of a pod when its 5 character suffix collides with
// the one of an earlier pod. A name includes the replicaset, so a collision can only happen between
// pods of the same replicaset, which are the pods d, d+deployments, d+2*deployments, ... in order.
// Replaying that group in order gives the same result as the upstream global set.
func PodName(seed any, ns, deployments, p int) string {
	nsName := fmt.Sprintf("ns-%d", ns)
	d := p % deployments
	rs := ReplicaSet(seed, ns, d)
	used := make(map[string]struct{}, p/deployments+1)
	name := ""
	for q := d; q <= p; q += deployments {
		name = rs + "-" + k8sHex(5, seed, nsName, "pod", q)
		for width := 6; ; width++ {
			if _, taken := used[name]; !taken {
				break
			}
			name = rs + "-" + k8sHex(width, seed, nsName, "pod", q)
		}
		used[name] = struct{}{}
	}
	return name
}

// StableHash returns a deterministic non-negative hash of its arguments (FNV-1a). The scenario
// templates use it, as the "hash" template function, to derive stable pseudo-random sample values
// without per-run randomness. It is unrelated to the SHA-256 hash used for names above.
func StableHash(parts ...any) int {
	h := fnv.New64a()
	for _, p := range parts {
		fmt.Fprint(h, p, "\x00")
	}
	return int(h.Sum64() >> 1)
}

const (
	mib = 1 << 20
	gib = 1 << 30
	// nodeMemTotal is the memory of every node.
	nodeMemTotal = 32 * gib
)

// nonIdleModes is the order of the non-idle CPU modes, which matters for the idle share (a float sum).
var nonIdleModes = []string{"user", "system", "iowait", "irq", "softirq", "steal", "nice"}

// formatFloat is the shortest representation that parses back to the same float64.
func formatFloat(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }

func asInt(v any) int {
	switch n := v.(type) {
	case int:
		return n
	case int32:
		return int(n)
	case int64:
		return int(n)
	case uint:
		return int(n)
	case uint32:
		return int(n)
	case uint64:
		return int(n)
	case float32:
		return int(n)
	case float64:
		return int(n)
	default:
		panic(fmt.Sprintf("template function expected a number, got %T", v))
	}
}

// containerSeries holds the values of the series of one container. The laws are the ones of the
// upstream generator: hashes of the seed and the names pick small integers, which are scaled. The
// float operations are the same and in the same order, so the results are bit for bit the upstream
// values.
type containerSeries struct {
	cpu, ws, rss, cache, creq, clim, mreq, mlim, fsr, fsw float64
}

func newContainerSeries(seed any, ns, pod, container string) containerSeries {
	h := func(tag string) uint64 { return k8sHash(seed, ns, pod, container, tag) }
	ws := float64((h("ws_base")%449 + 64) * mib)
	cpuReq := float64(h("cpu_req")%5+1) / 10.0
	memReq := float64((h("mem_req")%8 + 1) * 64 * mib)
	return containerSeries{
		cpu:   float64(h("cpu_rate")%50+1) / 100.0,
		ws:    ws,
		rss:   0.75 * ws,
		cache: 0.15 * ws,
		creq:  cpuReq,
		clim:  cpuReq * 2,
		mreq:  memReq,
		mlim:  memReq * 2,
		fsr:   0.1 + float64(h("fs_reads")%1000)/100.0,
		fsw:   0.05 + float64(h("fs_writes")%500)/100.0,
	}
}

func (c containerSeries) formatted() map[string]string {
	return map[string]string{
		"cpu": formatFloat(c.cpu), "ws": formatFloat(c.ws), "rss": formatFloat(c.rss), "cache": formatFloat(c.cache),
		"creq": formatFloat(c.creq), "clim": formatFloat(c.clim), "mreq": formatFloat(c.mreq), "mlim": formatFloat(c.mlim),
		"fsr": formatFloat(c.fsr), "fsw": formatFloat(c.fsw),
	}
}

// podPending reports whether the pod is in the Pending phase; every other pod is Running.
func podPending(seed any, pod string) bool {
	return k8sHash(seed, pod, "phase")%20 == 0
}

func nodeSlope(seed any, node string, cpu int, mode string) float64 {
	return float64(k8sHash(seed, node, cpu, mode)%5+1) / 100.0
}

// nodeNonIdle is the sum of the slopes of the non-idle modes of one CPU.
func nodeNonIdle(seed any, node string, cpu int) float64 {
	slopes := make([]float64, len(nonIdleModes))
	for i, mode := range nonIdleModes {
		slopes[i] = nodeSlope(seed, node, cpu, mode)
	}
	return pythonSum(slopes)
}

// pythonSum adds floats like Python's sum() does since 3.12 (Neumaier compensated summation), so that
// 1 - sum(slopes) is bit-identical to the upstream generator. A naive sum differs in the last bit.
func pythonSum(xs []float64) float64 {
	sum, c := 0.0, 0.0
	for _, x := range xs {
		t := sum + x
		if math.Abs(sum) >= math.Abs(x) {
			c += (sum - t) + x
		} else {
			c += (x - t) + sum
		}
		sum = t
	}
	if c != 0 && !math.IsInf(c, 0) && !math.IsNaN(c) {
		sum += c
	}
	return sum
}

func nodeMemAvailable(seed any, node string) float64 {
	frac := 0.3 + float64(k8sHash(seed, node, "mem_avail")%40)/100.0
	return float64(nodeMemTotal) * frac
}

// namespaceRollup returns the requests and limits summed over the pods of one namespace, in the
// order of the upstream generator.
func namespaceRollup(seed any, ns, podsPerNS, deployments, containers int) map[string]string {
	nsName := fmt.Sprintf("ns-%d", ns)
	var cpuReq, cpuLim, memReq, memLim float64
	for p := 0; p < podsPerNS; p++ {
		pod := PodName(seed, ns, deployments, p)
		for c := 0; c < containers; c++ {
			v := newContainerSeries(seed, nsName, pod, fmt.Sprintf("container-%d", c))
			cpuReq += v.creq
			cpuLim += v.clim
			memReq += v.mreq
			memLim += v.mlim
		}
	}
	return map[string]string{
		"cpureq": formatFloat(cpuReq), "cpulim": formatFloat(cpuLim),
		"memreq": formatFloat(memReq), "memlim": formatFloat(memLim),
	}
}

// Funcs are the template functions of the kubernetes-prometheus scenarios.
func Funcs() template.FuncMap {
	return template.FuncMap{
		// Names (upstream's SHA-256 naming).
		"k8sPodName": func(seed any, ns, deployments, p any) string {
			return PodName(seed, asInt(ns), asInt(deployments), asInt(p))
		},
		"k8sReplicaSet": func(seed any, ns, d any) string { return ReplicaSet(seed, asInt(ns), asInt(d)) },
		"k8sDeployment": func(ns, d any) string { return Deployment(asInt(ns), asInt(d)) },
		// A deterministic hash for sample values (FNV-1a).
		"hash": StableHash,
		// Values of the series of a container (cpu, ws, rss, cache, creq, clim, mreq, mlim, fsr, fsw).
		"k8sContainer": func(seed any, ns, pod, container string) map[string]string {
			return newContainerSeries(seed, ns, pod, container).formatted()
		},
		// Whether the pod is Pending (1) or Running (0).
		"k8sPending": func(seed any, pod string) int {
			if podPending(seed, pod) {
				return 1
			}
			return 0
		},
		"k8sNodeSlope": func(seed any, node string, cpu any, mode string) string {
			return formatFloat(nodeSlope(seed, node, asInt(cpu), mode))
		},
		"k8sNodeIdle": func(seed any, node string, cpu any) string {
			return formatFloat(1.0 - nodeNonIdle(seed, node, asInt(cpu)))
		},
		"k8sNodeMemAvailable": func(seed any, node string) string { return formatFloat(nodeMemAvailable(seed, node)) },
		"k8sNodeMemTotal":     func() string { return formatFloat(float64(nodeMemTotal)) },
		"k8sNodeMemAllocatable": func() string {
			return formatFloat(float64(nodeMemTotal) * 0.95)
		},
		"k8sNodeLoad": func(seed any, node string) string {
			return formatFloat(0.5 + float64(k8sHash(seed, node, "load")%200)/100.0)
		},
		"k8sRestSlope": func(seed any, node, verb string, idx any) string {
			base := 0.01 + float64(k8sHash(seed, node, "rest_client", verb)%100)/10000.0
			return formatFloat(base * float64(asInt(idx)+1))
		},
		// The share of the CPU of the cluster that is not idle.
		"k8sCPURatio": func(seed any, nodes, cpus any) string {
			var nonIdle float64
			for n := 0; n < asInt(nodes); n++ {
				for cpu := 0; cpu < asInt(cpus); cpu++ {
					nonIdle += nodeNonIdle(seed, fmt.Sprintf("node-%d", n), cpu)
				}
			}
			total := asInt(nodes) * asInt(cpus)
			if total == 0 {
				return formatFloat(0)
			}
			return formatFloat(nonIdle / float64(total))
		},
		"k8sNodeMemAvailableSum": func(seed any, nodes any) string {
			sum := 0.0
			for n := 0; n < asInt(nodes); n++ {
				sum += nodeMemAvailable(seed, fmt.Sprintf("node-%d", n))
			}
			return formatFloat(sum)
		},
		// The requests and limits of every namespace (cpureq, cpulim, memreq, memlim), summed over all
		// the pods of the cluster.
		"k8sRollups": func(seed any, namespaces, podsPerNS, deployments, containers any) []map[string]string {
			rollups := make([]map[string]string, asInt(namespaces))
			for ns := range rollups {
				rollups[ns] = namespaceRollup(seed, ns, asInt(podsPerNS), asInt(deployments), asInt(containers))
			}
			return rollups
		},
	}
}
