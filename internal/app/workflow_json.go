package app

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"time"
)

type workflowJSON Workflow

type workflowPattern map[string]workflowConditionJSON

type workflowConditionJSON struct {
	Alternatives []workflowAlternativeJSON        `json:"alternatives,omitempty"`
	Children     map[string]workflowConditionJSON `json:"children,omitempty"`
}

type workflowAlternativeJSON struct {
	Kind   string          `json:"kind"`
	Value  json.RawMessage `json:"value,omitempty"`
	Fields workflowPattern `json:"fields,omitempty"`
	Op     string          `json:"op,omitempty"`
	Text   string          `json:"text,omitempty"`
	Want   bool            `json:"want,omitempty"`
	Number float64         `json:"number,omitempty"`
	Offset time.Duration   `json:"offset,omitempty"`
}

func (w Workflow) MarshalJSON() ([]byte, error) {
	return marshalWorkflow(w)
}

func marshalWorkflow(w Workflow) ([]byte, error) {
	type caseJSON struct {
		When workflowPattern `json:"when"`
		Next string          `json:"next"`
	}
	type stepJSON struct {
		Name        string           `json:"name"`
		Kind        WorkflowStepKind `json:"kind"`
		Task        string           `json:"task,omitempty"`
		Timeout     *time.Duration   `json:"timeout,omitempty"`
		Retries     *int             `json:"retries,omitempty"`
		Next        string           `json:"next,omitempty"`
		Catch       string           `json:"catch,omitempty"`
		Wait        *time.Duration   `json:"wait,omitempty"`
		Cases       []caseJSON       `json:"cases,omitempty"`
		Default     string           `json:"default,omitempty"`
		FailMessage string           `json:"fail_message,omitempty"`
	}
	type definition struct {
		Name    string            `json:"name"`
		Start   string            `json:"start"`
		Timeout time.Duration     `json:"timeout"`
		Steps   []json.RawMessage `json:"steps"`
	}
	out := definition{Name: w.Name, Start: w.Start, Timeout: w.Timeout}
	out.Steps = make([]json.RawMessage, 0, len(w.Steps))
	steps := append([]WorkflowStep(nil), w.Steps...)
	sort.Slice(steps, func(i, j int) bool { return steps[i].Name < steps[j].Name })
	for _, step := range steps {
		item := stepJSON{Name: step.Name, Kind: step.Kind}
		switch step.Kind {
		case WorkflowStepTask:
			item.Task, item.Next, item.Catch = step.Task, step.Next, step.Catch
			item.Timeout, item.Retries = &step.Timeout, &step.Retries
		case WorkflowStepSwitch:
			item.Default = step.Default
			for _, c := range step.Cases {
				p, err := encodeWorkflowPattern(c.When)
				if err != nil {
					return nil, err
				}
				item.Cases = append(item.Cases, caseJSON{p, c.Next})
			}
		case WorkflowStepWait:
			item.Wait, item.Next = &step.Wait, step.Next
		case WorkflowStepFail:
			item.FailMessage = step.FailMessage
		case WorkflowStepSucceed:
		default:
			item.Task, item.Next, item.Catch = step.Task, step.Next, step.Catch
			item.Timeout, item.Retries, item.Wait = &step.Timeout, &step.Retries, &step.Wait
			item.Default, item.FailMessage = step.Default, step.FailMessage
			for _, c := range step.Cases {
				p, err := encodeWorkflowPattern(c.When)
				if err != nil {
					return nil, err
				}
				item.Cases = append(item.Cases, caseJSON{p, c.Next})
			}
		}
		raw, err := json.Marshal(item)
		if err != nil {
			return nil, err
		}
		out.Steps = append(out.Steps, raw)
	}
	return json.Marshal(out)
}

func (w *Workflow) UnmarshalJSON(data []byte) error {
	var raw struct {
		Name    string            `json:"name"`
		Start   string            `json:"start"`
		Timeout time.Duration     `json:"timeout"`
		Steps   []json.RawMessage `json:"steps"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	result := Workflow{Name: raw.Name, Start: raw.Start, Timeout: raw.Timeout}
	for _, encoded := range raw.Steps {
		var item struct {
			Kind        WorkflowStepKind `json:"kind"`
			Name        string           `json:"name"`
			Task        string           `json:"task"`
			Next        string           `json:"next"`
			Catch       string           `json:"catch"`
			Default     string           `json:"default"`
			FailMessage string           `json:"fail_message"`
			Timeout     time.Duration    `json:"timeout"`
			Wait        time.Duration    `json:"wait"`
			Retries     int              `json:"retries"`
			Cases       []struct {
				When workflowPattern `json:"when"`
				Next string          `json:"next"`
			} `json:"cases"`
		}
		if err := json.Unmarshal(encoded, &item); err != nil {
			return err
		}
		step := WorkflowStep{Name: item.Name, Kind: item.Kind, Task: item.Task, Next: item.Next, Catch: item.Catch, Default: item.Default, FailMessage: item.FailMessage, Timeout: item.Timeout, Wait: item.Wait, Retries: item.Retries}
		for _, c := range item.Cases {
			p, err := decodeWorkflowPattern(c.When)
			if err != nil {
				return err
			}
			step.Cases = append(step.Cases, WorkflowCase{When: p, Next: c.Next})
		}
		result.Steps = append(result.Steps, step)
	}
	*w = result
	return nil
}

func encodeWorkflowPattern(p Pattern) (workflowPattern, error) {
	out := make(workflowPattern, len(p))
	for field, c := range p {
		encoded := workflowConditionJSON{}
		if len(c.Children) > 0 {
			encoded.Children = make(map[string]workflowConditionJSON, len(c.Children))
		}
		for child, condition := range c.Children {
			nested, err := encodeWorkflowPattern(Pattern{child: condition})
			if err != nil {
				return nil, err
			}
			encoded.Children[child] = nested[child]
		}
		for _, alt := range c.Alternatives {
			a := workflowAlternativeJSON{}
			switch {
			case alt.Literal != nil:
				a.Kind = "literal"
				value, err := json.Marshal(alt.Literal.Value)
				if err != nil {
					return nil, err
				}
				a.Value = value
			case alt.Nested != nil:
				a.Kind = "nested"
				var err error
				a.Fields, err = encodeWorkflowPattern(Pattern(alt.Nested))
				if err != nil {
					return nil, err
				}
			case alt.Operator != nil:
				switch m := alt.Operator.(type) {
				case prefixMatcher:
					a.Kind, a.Text = "prefix", m.prefix
				case suffixMatcher:
					a.Kind, a.Text = "suffix", m.suffix
				case existsMatcher:
					a.Kind, a.Want = "exists", m.want
				case comparisonMatcher:
					a.Kind, a.Offset, a.Number = "comparison", m.durNow, m.numBound
					a.Op = []string{"gt", "gte", "lt", "lte"}[m.op]
					if m.kind == nowComparison {
						a.Text = "now"
					} else {
						a.Text = "number"
					}
				default:
					return nil, fmt.Errorf("unsupported workflow matcher %T", alt.Operator)
				}
			default:
				return nil, fmt.Errorf("empty workflow alternative")
			}
			encoded.Alternatives = append(encoded.Alternatives, a)
		}
		out[field] = encoded
	}
	return out, nil
}

func decodeWorkflowPattern(p workflowPattern) (Pattern, error) {
	out := make(Pattern, len(p))
	for field, c := range p {
		condition := FieldCondition{}
		if len(c.Children) > 0 {
			condition.Children = make(map[string]FieldCondition, len(c.Children))
		}
		for child, childCondition := range c.Children {
			decoded, err := decodeWorkflowPattern(workflowPattern{child: childCondition})
			if err != nil {
				return nil, err
			}
			condition.Children[child] = decoded[child]
		}
		for _, a := range c.Alternatives {
			alt := Alternative{}
			switch a.Kind {
			case "literal":
				var value any
				decoder := json.NewDecoder(bytes.NewReader(a.Value))
				decoder.UseNumber()
				if err := decoder.Decode(&value); err != nil {
					return nil, err
				}
				value, err := normalizeWorkflowJSONNumber(value)
				if err != nil {
					return nil, err
				}
				alt.Literal = &Literal{Value: value}
			case "nested":
				fields, err := decodeWorkflowPattern(a.Fields)
				if err != nil {
					return nil, err
				}
				alt.Nested = fields
			case "prefix":
				alt.Operator = prefixMatcher{prefix: a.Text}
			case "suffix":
				alt.Operator = suffixMatcher{suffix: a.Text}
			case "exists":
				alt.Operator = existsMatcher{want: a.Want}
			case "comparison":
				ops := map[string]comparisonOp{"gt": opGt, "gte": opGte, "lt": opLt, "lte": opLte}
				op, ok := ops[a.Op]
				if !ok {
					return nil, fmt.Errorf("invalid workflow comparison operator %q", a.Op)
				}
				m := comparisonMatcher{op: op, numBound: a.Number}
				if a.Text == "now" {
					m.kind, m.durNow, m.now = nowComparison, a.Offset, time.Now
				} else {
					m.kind = numericComparison
				}
				alt.Operator = m
			default:
				return nil, fmt.Errorf("invalid workflow alternative kind %q", a.Kind)
			}
			condition.Alternatives = append(condition.Alternatives, alt)
		}
		out[field] = condition
	}
	return out, nil
}

func normalizeWorkflowJSONNumber(value any) (any, error) {
	number, ok := value.(json.Number)
	if !ok {
		return value, nil
	}
	text := number.String()
	if integer, err := strconv.ParseInt(text, 10, 64); err == nil {
		return integer, nil
	}
	if integer, err := strconv.ParseUint(text, 10, 64); err == nil {
		return integer, nil
	}
	floating, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsInf(floating, 0) || math.IsNaN(floating) {
		return nil, fmt.Errorf("workflow numeric literal %q is out of range", text)
	}
	canonical, err := json.Marshal(floating)
	if err != nil {
		return nil, err
	}
	if string(canonical) != text {
		return nil, fmt.Errorf("workflow numeric literal %q cannot be represented without precision loss", text)
	}
	return floating, nil
}
