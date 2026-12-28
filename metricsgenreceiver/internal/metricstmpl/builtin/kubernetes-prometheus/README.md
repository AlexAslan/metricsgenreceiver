# kubernetes-prometheus

Simulates a Kubernetes cluster scraped by Prometheus: cAdvisor, kube-state-metrics, node-exporter, the
kubelet and a few kubernetes-mixin recording rules. The series layout follows the
[ClickBench timeseries](https://github.com/ClickHouse/ClickBench/tree/main/timeseries) dataset, and
the series counts match its size profiles exactly.

The workload is **two scenarios that are always used together**:

| Scenario | Series | `scale` | Contents |
|---|---|---|---|
| `builtin/kubernetes-prometheus/base` | 1,072 | `1` | Cluster-wide series that do not depend on the number of pods |
| `builtin/kubernetes-prometheus/pods` | 6,440 per shard | `N` | One shard of pods; every instance is another shard of the same cluster |

Total series: `1,072 + 6,440 × N`.

| `pods` scale `N` | Series | Size profile |
|---|---|---|
| 1 | 7,512 | S |
| 32 | 207,152 | M |
| 64 | 413,232 | L |
| 128 | 825,392 | XL |
| 256 | 1,649,712 | XXL |

Use `interval: 15s` up to `N = 64` and `10s` for `128`/`256` to match the reference sample rate.

## Why two scenarios

The receiver renders a scenario's metrics template once, keeps it in memory, and emits it once per
instance (`scale`). Only the resource attributes are rendered per instance, and the values are varied
per instance by a stateless function. So cost and memory depend on the size of the *template*, not on
`scale`.

An earlier version of this workload put the whole cluster into one template. Rendering and memory then
grew linearly with the series count (about 5 s and 4.5 GiB of allocations at `N = 32`, about 15 GiB at
`N = 256`). The reference counts happen to be exactly linear, `1,072 + 6,440 × N`, and no metric is
part fixed and part scaling, so the workload splits cleanly:

* the fixed 1,072 series go to `base`, rendered once;
* everything that grows with the number of pods goes to one shard in `pods`, rendered once, and `scale`
  repeats it. The shards are told apart by instance variables (below), not by an extra label.

Both templates are small and fixed, so startup time and memory do not grow with `N`. The per-interval
emit work is the same as before, since every series is still emitted, but it happens in `N` batches of
6,440 data points instead of one huge batch.

## What is in each scenario

### `base` (1,072 series)

| Job | Series | Notes |
|---|---|---|
| kubelet | 600 | `rest_client_request_duration_seconds_bucket`: 10 nodes × 5 verbs × 12 buckets |
| node-exporter | 350 | per node: `node_cpu_seconds_total` (4 CPUs × 8 modes), `node_memory_MemTotal_bytes`, `node_memory_MemAvailable_bytes`, `node_load1` |
| kube-state-metrics | 40 | `kube_node_status_allocatable` and `kube_node_status_capacity`: 10 nodes × 2 resources each |
| recording rules | 82 | `cluster:node_cpu:ratio_rate5m`, `:node_memory_MemAvailable_bytes:sum` and four `namespace_*` rollups (20 namespaces each) |

### `pods` (6,440 series per shard)

A shard is 20 namespaces × 10 pods = 200 pods, 2 containers each, with 2 deployments per namespace,
spread over 10 nodes.

| Job | Series | Notes |
|---|---|---|
| cAdvisor | 2,800 | 7 container metrics (CPU, memory working set, RSS, cache, swap, filesystem reads and writes) over 400 containers |
| kube-state-metrics | 3,040 | `kube_pod_info` (200), `kube_pod_status_phase` (1,000), `kube_pod_owner` (200), `kube_pod_container_resource_requests` and `_limits` (800 each), `kube_replicaset_owner` (40) |
| recording rules | 600 | `node_namespace_pod_container:...:sum_rate5m` (400), `namespace_workload_pod:kube_pod_owner:relabel` (200) |

Series are emitted by one resource per node for cAdvisor, node-exporter and the kubelet (matching the
`instance` label of a real scrape), and one resource each for kube-state-metrics and the recording rules.

## How shards get the reference names

Within one template the data point labels (`namespace`, `pod`, `container`, ...) are fixed, so by
default every instance would emit the same pod names. Instead of rendering the template once per
shard, `pods.yaml` uses **instance variables**: the pod, replicaset and deployment labels are
placeholders such as `${pod.3.7}` (pod 7 of namespace 3 of the shard), and the receiver fills them in
for each instance when it emits.

The values come from `pods-resource-attributes.json`, which is rendered once per instance. It computes
the names of the reference generator (`stream_gen.py`) for the pods of that shard and writes them as
`metricsgen.var.pod.3.7`, and so on. Those attributes are consumed when the instance is created and
are never emitted. See "Instance variables" in the main README.

Shard `K` of a cluster of `N` shards holds pods `[10K, 10K + 10)` of every namespace, which belong to
deployments `p mod D` of a cluster with `D = 10N / 5` deployments per namespace, and the replicasets of
deployments `[2K, 2K + 2)`. The names use SHA-256 like upstream (`kubernetes_prometheus.go` in this folder), including its
widening of a pod's hash suffix when two pods of a replicaset collide, which really happens once at
XXL (`ns-16`, pod 701).

The shard needs the size of the cluster to name its pods. It takes it from the `scale` of the
scenario (`{{.Scale}}` in the resource attributes template), so there is nothing to keep in sync.
If a collector generates only a part of the cluster (`instance_offset`), set `pod_scale` to the size of
the whole cluster.

The cost is one indexed string set per reference on each emission, measured at about 14 ns per data
point (roughly 10% of the emit time) with no extra allocations.

## Configuration

```yaml
receivers:
  metricsgen:
    interval: 15s
    scenarios:
      - path: builtin/kubernetes-prometheus/base
        scale: 1
        template_vars:
          pod_scale: 256   # keep equal to the scale of the pods scenario
      - path: builtin/kubernetes-prometheus/pods
        scale: 256
```

See `otelcol-kubernetes-prometheus.yaml` at the repository root for a complete collector config.

### Template variables

The shape variables **must be identical in both scenarios**, otherwise the two halves no longer
describe the same cluster and the series counts above no longer hold.

| Variable | Default | Used by | Meaning |
|---|---|---|---|
| `cluster` | `bench` | both | value of the `cluster` resource attribute |
| `nodes` | 10 | both | number of nodes |
| `namespaces` | 20 | both | number of namespaces |
| `pods_per_ns` | 10 | both | pods per namespace in a shard; has to be a multiple of `nodes` |
| `containers_per_pod` | 2 | both | containers per pod |
| `seed` | 1729 | `pods` | seed of the names |
| `cpus_per_node` | 4 | `base` | CPUs per node |
| `pod_scale` | 1 | `base` | the `scale` of `pods`; only sizes the namespace rollup values so they roughly match the pod total |
| `pod_scale` | `scale` | `pods` | only with `instance_offset`: the size of the whole cluster |

Changing the shape changes the series counts. The `1,072` / `6,440` constants in the tests are for the
defaults, and the name parity with the reference dataset is only guaranteed for the default shape and `seed`
(`nodes` has to divide `pods_per_ns` so that every shard places a pod on the same node as upstream).

## What matches the reference dataset

With `seed: 1729`, `interval: 15s`, `timestamp_jitter: per_series` and the default shape, the output is
**sample-for-sample identical** to the reference generator: same series, same timestamps (to the
millisecond), same values (to the last bit).

Checked by tests:

* `TestKubernetesPrometheusMatchesReferenceSamples` (receiver package): base + pods at scale 2 for 8
  intervals, 13,952 series. Every series (all labels, every timestamp, every float64 bit pattern) is
  digested per metric and compared with `testdata/samples_scale2.json`.
* `TestKubernetesPrometheusMatchesReferenceLabels`: names and relations of pods, replicasets,
  deployments and nodes at scale 2.
* the pod, replicaset and deployment names at scale 1, 2, 32 and 256 (`testdata/names_*.json`),
  including the one colliding pod at 256;
* the number of series for the five profiles, and that all series of a cluster are unique.

Also checked by hand, not committed: scale 1 for 120 intervals (7,512 series), identical in the same way.
Not checked: samples at 32 and above (names are), and shapes other than the default.

How it is done:

* **Names and values** come from Go helpers (`kubernetes_prometheus.go`) that port the reference
  `stable_hash` (SHA-256) and its value rules. The base values are baked into `base.yaml` when it is
  rendered. Pod values are rendered per shard into the `pods-resource-attributes.json` template as
  `metricsgen.var.*` attributes, and `pods.yaml` references them as `${...}` through instance variables
  (`metricsgen.value` for numbers).
* **Counters** carry the `linear` hint: the value is `slope x seconds since start_time`, the reference law.
  Everything else is `constant`, which the receiver leaves untouched.
* **Timestamps** use `timestamp_jitter: per_series`, a port of the reference phase and wobble.
* Float sums follow Python's `sum()` (compensated since 3.12); see `pythonSum`.

The expected values were generated once, outside of the repository, by running the reference generator
(`timeseries/lib/stream_gen.py`, seed 1729) and digesting its output. They cannot be regenerated from the
repository.

The `seed` template variable and the receiver `seed` should both be `1729`: the first drives names and
values, the second the timestamp phases.

## Limitations

* `scale` on `base` must stay `1`; a larger value would repeat the cluster-wide series.
* `scale` no longer means "number of clusters". For several clusters, repeat the pair with a different
  `cluster` template variable.
* Churn on `pods` replaces a whole 200-pod shard at a time; the replacement shard has pod names beyond
  the ones of the original cluster.
* `pods_per_ns`, `nodes`, `namespaces`, `containers_per_pod` and `seed` other than the defaults give
  consistent clusters of the expected size, but not the reference output.
* Each pod shard carries about 5,100 resource attributes (the per-pod values), rendered once at startup.
  Measured at `N = 256` (base + pods, `timestamp_jitter: per_series`, Apple silicon laptop): about 2.1 s and
  1.8 GiB of allocations to render the templates and create the 256 instances, and 1.5 s more for the first
  complete interval of 1,649,712 data points, which includes the one-time label hashing of `per_series`.
  The per-shard attributes are a JSON template because the YAML parser made this step 4x slower.
