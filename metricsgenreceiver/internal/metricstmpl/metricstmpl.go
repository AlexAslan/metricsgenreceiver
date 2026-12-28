package metricstmpl

import (
	"bytes"
	"embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"text/template"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"gopkg.in/yaml.v3"

	kubernetesprometheus "github.com/elastic/metricsgenreceiver/metricsgenreceiver/internal/metricstmpl/builtin/kubernetes-prometheus"

	"net"
)

// Only the scenario templates are embedded, not the Go packages, READMEs and test data next to them.
// Scenarios in a subfolder of builtin are YAML or JSON.
//
//go:embed builtin/*.json builtin/*.yaml builtin/*/*.yaml builtin/*/*.json
var fsys embed.FS

func RenderMetricsTemplate(path string, templateModel any) (pmetric.Metrics, error) {
	funcMap := template.FuncMap{
		"add":     func(a, b any) int { return toInt(a) + toInt(b) },
		"sub":     func(a, b any) int { return toInt(a) - toInt(b) },
		"mul":     func(a, b any) int { return toInt(a) * toInt(b) },
		"div":     func(a, b any) int { return toInt(a) / toInt(b) },
		"mod":     func(a, b any) int { return toInt(a) % toInt(b) },
		"maxInt":  func(a, b any) int { return max(toInt(a), toInt(b)) },
		"decimal": decimal,
		"dict":    dict,
		"list":    func(v ...any) []any { return v },
		// loop returns from..to inclusive. A slice, not a channel fed by a goroutine: the goroutine
		// handoff per element dominated the rendering of large per-instance templates.
		"loop": func(from, to int) []int {
			if to < from {
				return nil
			}
			s := make([]int, 0, to-from+1)
			for i := from; i <= to; i++ {
				s = append(s, i)
			}
			return s
		},
	}

	for name, f := range kubernetesprometheus.Funcs() {
		funcMap[name] = f
	}

	for _, ext := range []string{".json", ".yaml", ".yml"} {
		p := path + ext
		var tpl *template.Template
		var err error
		if strings.HasPrefix(p, "builtin/") {
			tpl, err = template.New(p).Funcs(funcMap).ParseFS(fsys, p)
		} else {
			tpl, err = template.New(p).Funcs(funcMap).ParseFiles(p)
		}
		if err != nil {
			continue
		}

		buf := new(bytes.Buffer)
		err = tpl.ExecuteTemplate(buf, filepath.Base(p), templateModel)
		if err != nil {
			return pmetric.Metrics{}, err
		}
		b := buf.Bytes()
		if strings.HasSuffix(p, ".yaml") || strings.HasSuffix(p, ".yml") {
			var m map[string]any
			if err = yaml.Unmarshal(b, &m); err != nil {
				return pmetric.Metrics{}, err
			}
			b, err = json.Marshal(m)
			if err != nil {
				return pmetric.Metrics{}, err
			}
		}
		metricsUnmarshaler := &pmetric.JSONUnmarshaler{}
		metrics, err := metricsUnmarshaler.UnmarshalMetrics(b)
		return metrics, err
	}
	return pmetric.Metrics{}, fmt.Errorf("no .json/.yaml/.yml template file found for %s", path)
}

func GetResources(path string, startTime time.Time, scale int, vars map[string]any, r *rand.Rand, instanceOffset uint) ([]pcommon.Resource, error) {
	startTimeString := startTime.Format(time.RFC3339)
	resources := make([]pcommon.Resource, scale)
	for i := 0; i < scale; i++ {
		resource, err := RenderResource(path, i, scale, startTimeString, vars, r, instanceOffset)
		if err != nil {
			return nil, err
		}
		resources[i] = resource
	}
	return resources, nil
}

func RenderResource(path string, id, scale int, startTimeString string, vars map[string]any, r *rand.Rand, instanceOffset uint) (pcommon.Resource, error) {
	metricsTemplate, err := RenderMetricsTemplate(path+"-resource-attributes", &resourceTemplateModel{
		instanceID:        id,
		Scale:             scale,
		InstanceStartTime: startTimeString,
		Vars:              vars,
		rand:              r,
		instanceOffset:    instanceOffset,
	})
	if err != nil {
		return pcommon.Resource{}, err
	}
	return metricsTemplate.ResourceMetrics().At(0).Resource(), nil
}

type resourceTemplateModel struct {
	instanceID int
	// Scale is the scale of the scenario the instance belongs to.
	Scale int
	Vars  map[string]any

	InstanceStartTime string
	rand              *rand.Rand
	instanceOffset    uint
}

func (m *resourceTemplateModel) randByte() byte {
	return byte(m.rand.Int())
}

// InstanceID returns the instance ID based on the instance offset.
func (t *resourceTemplateModel) InstanceID() int {
	return t.instanceID + int(t.instanceOffset)
}

func (t *resourceTemplateModel) RandomIPv4() string {
	return net.IPv4(t.randByte(), t.randByte(), t.randByte(), t.randByte()).String()
}

func (t *resourceTemplateModel) RandomIPv6() string {
	var buf = make([]byte, net.IPv6len)
	t.rand.Read(buf)
	return net.IP(buf).String()
}

func (t *resourceTemplateModel) RandomMAC() string {
	var mac net.HardwareAddr
	// Set the local bit
	mac = append(mac, t.randByte()|2, t.randByte(), t.randByte(), t.randByte(), t.randByte())
	return mac.String()
}

func (t *resourceTemplateModel) UUID() string {
	uid, _ := uuid.NewRandomFromReader(t.rand)
	return uid.String()
}

func (t *resourceTemplateModel) RandomHex(len int) string {
	var buf = make([]byte, len/2)
	t.rand.Read(buf)
	return hex.EncodeToString(buf)
}

func (t *resourceTemplateModel) RandomIntn(n int) int {
	return t.rand.Intn(n)
}

func (t *resourceTemplateModel) RandomFrom(s ...string) string {
	return s[t.rand.Intn(len(s))]
}

func (t *resourceTemplateModel) ModFrom(mod int, s ...string) string {
	return s[mod%len(s)]
}

func (t *resourceTemplateModel) Mod(x, y int) int {
	return x % y
}

// toInt converts the numeric types that template variables may carry (YAML and JSON decoding
// produce int, int64, uint64 or float64 depending on the source) into an int.
func toInt(v any) int {
	switch n := v.(type) {
	case nil:
		return 0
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

// decimal formats num/den with the given number of fractional digits.
func decimal(num, den, digits any) string {
	return fmt.Sprintf("%.*f", toInt(digits), float64(toInt(num))/float64(toInt(den)))
}

func dict(kv ...any) map[string]any {
	m := make(map[string]any, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		m[fmt.Sprint(kv[i])] = kv[i+1]
	}
	return m
}
