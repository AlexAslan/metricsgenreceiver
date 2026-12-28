package metricsgenreceiver

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/elastic/metricsgenreceiver/metricsgenreceiver/internal/dp"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

// Instance variables let a template give the same data point a different attribute value, or a
// different value, in every instance, without rendering the template once per instance.
//
// A data point attribute whose whole string value is "${name}" is a reference. Each instance gets a
// value for every referenced name from the resource attributes rendered by the scenario's
// "-resource-attributes" template, as the attribute "metricsgen.var.<name>". Those attributes are
// consumed when the instance is created and are never emitted.
//
// The special attribute "metricsgen.value" with a "${name}" value does not become a label. It sets
// the value of the data point for each instance, before the generation hint of the metric is
// applied: with the "constant" class the instance value is emitted as it is, with the "linear"
// class it is the slope of the counter.
//
// The references are found once per scenario. Per instance, the values are kept in slices indexed
// by variable, so resolving a reference on each emission is one indexed read and one set.
const (
	instanceVarAttrPrefix = "metricsgen.var."
	instanceValueAttr     = "metricsgen.value"
	instanceVarOpen       = "${"
	instanceVarClose      = "}"
)

type attrRef struct {
	key    string
	varIdx int
}

type instanceVarPlan struct {
	// names are the distinct referenced variable names; a variable's index is its position.
	names []string
	// numeric reports which variables are used as data point values and have to be numbers.
	numeric []bool
	// refs holds, for each template data point in ForEachDataPoint order, the attributes that
	// reference a variable. Most entries are nil.
	refs [][]attrRef
	// valueVar holds, for each template data point, the variable that sets its value, or -1.
	valueVar []int
	// attrIndex maps the resource attribute key of each variable (prefix included) to its index, so
	// bind can read all of them in one pass over the attributes. Map.Get is a linear scan, which
	// is quadratic for the thousands of variables a large instance can have.
	attrIndex map[string]int
}

// instanceVarValues are the values of the variables of one instance.
type instanceVarValues struct {
	strs []string
	nums []float64
}

// planInstanceVars returns the references of the template, or nil if it has none. It removes the
// metricsgen.value attributes from the template.
func planInstanceVars(m *pmetric.Metrics) (*instanceVarPlan, error) {
	n := m.DataPointCount()
	plan := &instanceVarPlan{refs: make([][]attrRef, n), valueVar: make([]int, n)}
	index := map[string]int{}
	variable := func(name string) int {
		i, seen := index[name]
		if !seen {
			i = len(plan.names)
			index[name] = i
			plan.names = append(plan.names, name)
			plan.numeric = append(plan.numeric, false)
		}
		return i
	}
	var planErr error
	dp.ForEachDataPoint(m, func(idx int, _ pcommon.Resource, _ pcommon.InstrumentationScope, mt pmetric.Metric, d dp.DataPoint) {
		plan.valueVar[idx] = -1
		attrs := d.Attributes()
		attrs.Range(func(k string, v pcommon.Value) bool {
			name, ok := instanceVarName(v)
			if !ok {
				return true
			}
			i := variable(name)
			if k == instanceValueAttr {
				if _, isNumber := d.(pmetric.NumberDataPoint); !isNumber && planErr == nil {
					planErr = fmt.Errorf("metric %s: %s is only supported on number data points", mt.Name(), instanceValueAttr)
				}
				plan.numeric[i] = true
				plan.valueVar[idx] = i
				return true
			}
			plan.refs[idx] = append(plan.refs[idx], attrRef{key: k, varIdx: i})
			return true
		})
		attrs.Remove(instanceValueAttr)
	})
	if planErr != nil {
		return nil, planErr
	}
	if len(plan.names) == 0 {
		return nil, nil
	}
	plan.attrIndex = make(map[string]int, len(plan.names))
	for i, name := range plan.names {
		plan.attrIndex[instanceVarAttrPrefix+name] = i
	}
	return plan, nil
}

func instanceVarName(v pcommon.Value) (string, bool) {
	if v.Type() != pcommon.ValueTypeStr {
		return "", false
	}
	s := v.Str()
	if len(s) <= len(instanceVarOpen)+len(instanceVarClose) || !strings.HasPrefix(s, instanceVarOpen) || !strings.HasSuffix(s, instanceVarClose) {
		return "", false
	}
	return s[len(instanceVarOpen) : len(s)-len(instanceVarClose)], true
}

// bind reads the values of one instance from its resource and removes the variable attributes from
// the resource. It reports every variable the instance is missing or cannot parse.
func (p *instanceVarPlan) bind(res pcommon.Resource) (instanceVarValues, error) {
	if p == nil {
		return instanceVarValues{}, nil
	}
	vals := instanceVarValues{strs: make([]string, len(p.names)), nums: make([]float64, len(p.names))}
	found := make([]bool, len(p.names))
	var problems []string
	res.Attributes().Range(func(k string, v pcommon.Value) bool {
		if i, ok := p.attrIndex[k]; ok {
			found[i] = true
			vals.strs[i] = v.AsString()
		}
		return true
	})
	for i, name := range p.names {
		if !found[i] {
			problems = append(problems, name+" is missing")
			continue
		}
		if p.numeric[i] {
			f, err := strconv.ParseFloat(vals.strs[i], 64)
			if err != nil {
				problems = append(problems, fmt.Sprintf("%s is not a number: %q", name, vals.strs[i]))
				continue
			}
			vals.nums[i] = f
		}
	}
	if len(problems) > 0 {
		const show = 3
		more := ""
		if len(problems) > show {
			more = fmt.Sprintf(" (and %d more)", len(problems)-show)
			problems = problems[:show]
		}
		return instanceVarValues{}, fmt.Errorf("instance variables of the resource attributes template (%s<name>): %s%s", instanceVarAttrPrefix, strings.Join(problems, "; "), more)
	}
	res.Attributes().RemoveIf(func(k string, _ pcommon.Value) bool {
		return strings.HasPrefix(k, instanceVarAttrPrefix)
	})
	return vals, nil
}

// apply resolves the references of the data point with the given index.
func (p *instanceVarPlan) apply(idx int, d dp.DataPoint, vals instanceVarValues) {
	if refs := p.refs[idx]; refs != nil {
		attrs := d.Attributes()
		for _, r := range refs {
			attrs.PutStr(r.key, vals.strs[r.varIdx])
		}
	}
	if i := p.valueVar[idx]; i >= 0 {
		n := d.(pmetric.NumberDataPoint)
		if n.ValueType() == pmetric.NumberDataPointValueTypeInt {
			n.SetIntValue(int64(vals.nums[i]))
		} else {
			n.SetDoubleValue(vals.nums[i])
		}
	}
}
