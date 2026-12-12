package app

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"relay/internal/retry"
)

var dayDurationPattern = regexp.MustCompile(`[0-9]+d`)

// Workflow timing bounds. A workflow may run for a long time (it can wait and
// loop), so it has its own budget rather than reusing the much shorter
// per-handler MaxTimeout.
const (
	// DefaultWorkflowTimeout is applied to a workflow that omits `timeout`.
	DefaultWorkflowTimeout = 90 * 24 * time.Hour

	// MinWorkflowTimeout and MaxWorkflowTimeout bound a workflow's total wall
	// time. A workflow timeout is longer than a single task's timeout because it
	// covers every step, wait, retry, and loop in the graph.
	MinWorkflowTimeout = time.Second
	MaxWorkflowTimeout = DefaultWorkflowTimeout

	// MinWaitDuration and MaxWaitDuration bound a `wait` step. A wait is a
	// first-class delay, not a busy loop, so it is always at least one second.
	MinWaitDuration = time.Second
	MaxWaitDuration = DefaultWorkflowTimeout
)

// WorkflowStepKind identifies what a workflow step does. Exactly one kind is
// configured per step, and it determines the fields that may accompany it.
type WorkflowStepKind string

const (
	// WorkflowStepTask invokes a handler (module.function).
	WorkflowStepTask WorkflowStepKind = "task"
	// WorkflowStepSwitch routes based on event-like field conditions.
	WorkflowStepSwitch WorkflowStepKind = "switch"
	// WorkflowStepWait delays for a configured duration.
	WorkflowStepWait WorkflowStepKind = "wait"
	// WorkflowStepSucceed terminates the workflow successfully.
	WorkflowStepSucceed WorkflowStepKind = "succeed"
	// WorkflowStepFail terminates the workflow as failed.
	WorkflowStepFail WorkflowStepKind = "fail"
)

// Workflow is one declarative state machine from the template's `workflows`
// list. Start names the initial step, Timeout bounds the whole run, and Steps
// are the normalized graph.
type Workflow struct {
	Name    string
	Start   string
	Timeout time.Duration
	Steps   []WorkflowStep
}

// WorkflowCase is one ordered switch alternative. When all conditions in When
// match the workflow's current data, Next is taken. Cases are evaluated in
// declaration order; Default is used when none match.
type WorkflowCase struct {
	When Pattern
	Next string
}

// WorkflowStep is one node of a workflow graph. Exactly one of Task, Switch,
// Wait, Succeed, or Fail is meaningful; Kind records which. The remaining
// fields are the kind-specific configuration described on each field.
type WorkflowStep struct {
	Name string
	Kind WorkflowStepKind

	// Task is the handler invoked by a task step. Timeout and Retries follow the
	// same rules as event/schedule handlers. Next is the success transition and
	// Catch is the optional failure transition.
	Task    string
	Timeout time.Duration
	Retries int
	Next    string
	Catch   string

	// Wait is the delay of a wait step. Next is its transition.
	Wait time.Duration

	// Cases and Default are the routing configuration of a switch step.
	Cases   []WorkflowCase
	Default string

	// FailMessage is the operator-facing reason of a fail step.
	FailMessage string
}

// rawWorkflows decodes the top-level `workflows` sequence into YAML nodes so
// each workflow (and each nested step) can be validated strictly: unknown keys
// are rejected instead of being silently ignored by yaml.v3.
type rawWorkflows []*yaml.Node

// UnmarshalYAML decodes the optional `workflows` sequence. A null value is
// treated as an omitted key (the historical optional-list behavior).
func (r *rawWorkflows) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind == yaml.ScalarNode && value.ShortTag() == "!!null" {
		*r = nil
		return nil
	}
	if value.Kind != yaml.SequenceNode {
		return fmt.Errorf("workflows must be a sequence")
	}
	*r = append((*r)[:0], value.Content...)
	return nil
}

var (
	workflowKeys = []string{"name", "start", "timeout", "steps"}

	workflowStepKeys = []string{
		"name", "task", "switch", "wait", "succeed", "fail",
		"next", "catch", "timeout", "retries", "default",
	}

	workflowSwitchKeys = []string{"cases", "default"}

	workflowCaseKeys = []string{"when", "next"}
)

// parseWorkflows parses and validates the optional `workflows` list. Workflow
// names are unique per app and follow the same conservative name rule as app and
// service names. now is the temporal clock forwarded to switch conditions.
func parseWorkflows(raw rawWorkflows, now func() time.Time) ([]Workflow, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	workflows := make([]Workflow, 0, len(raw))
	seen := make(map[string]bool, len(raw))
	for i := range raw {
		wf, err := parseWorkflow(raw[i], i+1, now)
		if err != nil {
			return nil, err
		}
		if seen[wf.Name] {
			return nil, fmt.Errorf(
				"duplicate workflow name %q: each workflow name may be declared only once per app",
				wf.Name)
		}
		seen[wf.Name] = true
		workflows = append(workflows, wf)
	}
	return workflows, nil
}

// parseWorkflow parses one workflow mapping strictly.
func parseWorkflow(node *yaml.Node, index int, now func() time.Time) (Workflow, error) {
	fields, err := strictMapping(node, fmt.Sprintf("workflow %d", index), workflowKeys)
	if err != nil {
		return Workflow{}, err
	}
	name, err := requiredString(fields["name"], fmt.Sprintf("workflow %d", index), "name")
	if err != nil {
		return Workflow{}, err
	}
	if err := validServiceScheduleName("workflow", name); err != nil {
		return Workflow{}, err
	}
	path := fmt.Sprintf("workflow %q", name)

	start, err := requiredString(fields["start"], path, "start")
	if err != nil {
		return Workflow{}, err
	}
	timeout, err := resolveWorkflowTimeout(fields["timeout"], path)
	if err != nil {
		return Workflow{}, err
	}

	stepsNode := fields["steps"]
	if stepsNode == nil {
		return Workflow{}, fmt.Errorf("%s: steps are required", path)
	}
	if stepsNode.Kind != yaml.SequenceNode || len(stepsNode.Content) == 0 {
		return Workflow{}, fmt.Errorf("%s: steps must be a non-empty sequence", path)
	}
	steps := make([]WorkflowStep, 0, len(stepsNode.Content))
	seenSteps := make(map[string]bool, len(stepsNode.Content))
	for i := range stepsNode.Content {
		step, err := parseWorkflowStep(stepsNode.Content[i], path, i+1, now)
		if err != nil {
			return Workflow{}, err
		}
		if seenSteps[step.Name] {
			return Workflow{}, fmt.Errorf(
				"%s: duplicate step name %q: each step name may be declared only once per workflow",
				path, step.Name)
		}
		seenSteps[step.Name] = true
		steps = append(steps, step)
	}

	wf := Workflow{
		Name:    name,
		Start:   start,
		Timeout: timeout,
		Steps:   steps,
	}
	if err := validateWorkflowGraph(&wf); err != nil {
		return Workflow{}, err
	}
	return wf, nil
}

// parseWorkflowStep parses one step. The step kind is inferred from exactly one
// of task/switch/wait/succeed/fail, and only that kind's companion keys are
// accepted.
func parseWorkflowStep(node *yaml.Node, workflowPath string, index int, now func() time.Time) (WorkflowStep, error) {
	path := fmt.Sprintf("%s: step %d", workflowPath, index)
	fields, err := strictMapping(node, path, workflowStepKeys)
	if err != nil {
		return WorkflowStep{}, err
	}
	name, err := requiredString(fields["name"], path, "name")
	if err != nil {
		return WorkflowStep{}, err
	}
	if err := validServiceScheduleName("workflow step", name); err != nil {
		return WorkflowStep{}, err
	}
	path = fmt.Sprintf("%s: step %q", workflowPath, name)

	kind, err := workflowStepKind(fields, path)
	if err != nil {
		return WorkflowStep{}, err
	}
	step := WorkflowStep{Name: name, Kind: kind}

	// Validate each kind's allowed companion keys. Unknown keys were already
	// rejected; these checks reject a known key used with the wrong kind.
	if kind != WorkflowStepTask {
		for _, key := range []string{"task", "catch", "timeout", "retries"} {
			if fields[key] != nil {
				return WorkflowStep{}, fmt.Errorf(
					"%s: %s is only valid on a task step", path, key)
			}
		}
	}
	if kind != WorkflowStepSwitch && fields["default"] != nil {
		return WorkflowStep{}, fmt.Errorf(
			"%s: default is only valid on a switch step", path)
	}
	if kind != WorkflowStepTask && kind != WorkflowStepWait && fields["next"] != nil {
		return WorkflowStep{}, fmt.Errorf(
			"%s: next is only valid on a task or wait step", path)
	}
	switch kind {
	case WorkflowStepTask:
		if err := parseTaskStep(&step, fields, path); err != nil {
			return WorkflowStep{}, err
		}
	case WorkflowStepSwitch:
		if err := parseSwitchStep(&step, fields, path, now); err != nil {
			return WorkflowStep{}, err
		}
	case WorkflowStepWait:
		if err := parseWaitStep(&step, fields, path); err != nil {
			return WorkflowStep{}, err
		}
	case WorkflowStepSucceed:
		if err := parseSucceedStep(fields, path); err != nil {
			return WorkflowStep{}, err
		}
	case WorkflowStepFail:
		if err := parseFailStep(&step, fields, path); err != nil {
			return WorkflowStep{}, err
		}
	default:
		// Unreachable: workflowStepKind only returns known kinds.
		return WorkflowStep{}, fmt.Errorf("%s: invalid step kind", path)
	}
	return step, nil
}

// workflowStepKind returns the step's single configured kind, rejecting zero or
// multiple kind keys.
func workflowStepKind(fields map[string]*yaml.Node, path string) (WorkflowStepKind, error) {
	var kind WorkflowStepKind
	count := 0
	for key, candidate := range map[string]WorkflowStepKind{
		"task":    WorkflowStepTask,
		"switch":  WorkflowStepSwitch,
		"wait":    WorkflowStepWait,
		"succeed": WorkflowStepSucceed,
		"fail":    WorkflowStepFail,
	} {
		if fields[key] == nil {
			continue
		}
		count++
		kind = candidate
	}
	if count == 0 {
		return "", fmt.Errorf(
			"%s: exactly one of task, switch, wait, succeed, or fail is required", path)
	}
	if count > 1 {
		return "", fmt.Errorf(
			"%s: exactly one of task, switch, wait, succeed, or fail is allowed", path)
	}
	return kind, nil
}

func parseTaskStep(step *WorkflowStep, fields map[string]*yaml.Node, path string) error {
	task, err := requiredString(fields["task"], path, "task")
	if err != nil {
		return err
	}
	if err := validateHandler(task); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	step.Task = task
	timeout, err := resolveTimeoutString(fields["timeout"], path, "timeout")
	if err != nil {
		return err
	}
	step.Timeout = timeout
	retries, err := resolveRetriesNode(fields["retries"], path)
	if err != nil {
		return err
	}
	step.Retries = retries
	if step.Next, err = requiredString(fields["next"], path, "next"); err != nil {
		return err
	}
	if fields["catch"] != nil {
		catch, err := requiredString(fields["catch"], path, "catch")
		if err != nil {
			return err
		}
		step.Catch = catch
	}
	return nil
}

func parseSwitchStep(step *WorkflowStep, fields map[string]*yaml.Node, path string, now func() time.Time) error {
	switchNode := fields["switch"]
	if switchNode == nil {
		return fmt.Errorf("%s: switch is required", path)
	}

	var casesNode *yaml.Node
	var defaultNode *yaml.Node
	switch switchNode.Kind {
	case yaml.SequenceNode:
		casesNode = switchNode
		defaultNode = fields["default"]
	case yaml.MappingNode:
		nested, err := strictMapping(switchNode, path+": switch", workflowSwitchKeys)
		if err != nil {
			return err
		}
		if fields["default"] != nil {
			return fmt.Errorf(
				"%s: default must be declared either beside switch or inside it, not both", path)
		}
		casesNode = nested["cases"]
		defaultNode = nested["default"]
	default:
		return fmt.Errorf("%s: switch must be a sequence of cases or a mapping", path)
	}
	if casesNode == nil || casesNode.Kind != yaml.SequenceNode || len(casesNode.Content) == 0 {
		return fmt.Errorf("%s: switch must declare at least one case", path)
	}
	defaultName, err := requiredString(defaultNode, path, "default")
	if err != nil {
		return err
	}
	step.Default = defaultName

	step.Cases = make([]WorkflowCase, 0, len(casesNode.Content))
	for i := range casesNode.Content {
		casePath := fmt.Sprintf("%s: switch case %d", path, i+1)
		caseFields, err := strictMapping(casesNode.Content[i], casePath, workflowCaseKeys)
		if err != nil {
			return err
		}
		whenNode := caseFields["when"]
		if whenNode == nil {
			return fmt.Errorf("%s: when is required", casePath)
		}
		if whenNode.Kind != yaml.MappingNode {
			return fmt.Errorf("%s: when must be a condition mapping", casePath)
		}
		var rawPattern map[string]any
		if err := whenNode.Decode(&rawPattern); err != nil {
			return fmt.Errorf("%s: decode when: %w", casePath, err)
		}
		if len(rawPattern) == 0 {
			return fmt.Errorf("%s: when must contain at least one condition", casePath)
		}
		if err := validatePatternLimits(rawPattern); err != nil {
			return fmt.Errorf("%s: %w", casePath, err)
		}
		pattern := make(Pattern, len(rawPattern))
		for field, cond := range rawPattern {
			parsed, err := parseFieldCondition(field, cond, now)
			if err != nil {
				return fmt.Errorf("%s: %w", casePath, err)
			}
			pattern[field] = parsed
		}
		next, err := requiredString(caseFields["next"], casePath, "next")
		if err != nil {
			return err
		}
		step.Cases = append(step.Cases, WorkflowCase{When: pattern, Next: next})
	}
	return nil
}

func parseWaitStep(step *WorkflowStep, fields map[string]*yaml.Node, path string) error {
	wait, err := requiredString(fields["wait"], path, "wait")
	if err != nil {
		return err
	}
	d, err := parseWorkflowDuration(wait)
	if err != nil {
		return fmt.Errorf("%s: invalid wait %q", path, wait)
	}
	if d < MinWaitDuration {
		return fmt.Errorf("%s: wait %s must be at least %s", path, d, MinWaitDuration)
	}
	if d > MaxWaitDuration {
		return fmt.Errorf("%s: wait %s must not exceed %s", path, d, MaxWaitDuration)
	}
	step.Wait = d
	if step.Next, err = requiredString(fields["next"], path, "next"); err != nil {
		return err
	}
	return nil
}

func parseSucceedStep(fields map[string]*yaml.Node, path string) error {
	node := fields["succeed"]
	if node == nil {
		return fmt.Errorf("%s: succeed is required", path)
	}
	if node.Kind != yaml.ScalarNode || node.ShortTag() != "!!bool" {
		return fmt.Errorf("%s: succeed must be true", path)
	}
	ok, err := strconv.ParseBool(node.Value)
	if err != nil || !ok {
		return fmt.Errorf("%s: succeed must be true; use a fail step for failure", path)
	}
	return nil
}

func parseFailStep(step *WorkflowStep, fields map[string]*yaml.Node, path string) error {
	message, err := requiredString(fields["fail"], path, "fail")
	if err != nil {
		return err
	}
	if strings.TrimSpace(message) == "" {
		return fmt.Errorf("%s: fail must include a non-empty reason", path)
	}
	step.FailMessage = message
	return nil
}

// resolveWorkflowTimeout parses the optional workflow `timeout`. An omitted
// value yields DefaultWorkflowTimeout; invalid, too short, or too long values are
// rejected.
func resolveWorkflowTimeout(node *yaml.Node, path string) (time.Duration, error) {
	raw, err := optionalString(node, path, "timeout")
	if err != nil {
		return 0, err
	}
	if raw == "" {
		return DefaultWorkflowTimeout, nil
	}
	d, err := parseWorkflowDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: invalid timeout %q", path, raw)
	}
	if d < MinWorkflowTimeout {
		return 0, fmt.Errorf("%s: timeout %s must be at least %s", path, d, MinWorkflowTimeout)
	}
	if d > MaxWorkflowTimeout {
		return 0, fmt.Errorf("%s: timeout %s must not exceed %s", path, d, MaxWorkflowTimeout)
	}
	return d, nil
}

func parseWorkflowDuration(raw string) (time.Duration, error) {
	var parseErr error
	expanded := dayDurationPattern.ReplaceAllStringFunc(raw, func(part string) string {
		if parseErr != nil {
			return part
		}
		days, err := strconv.ParseUint(strings.TrimSuffix(part, "d"), 10, 64)
		if err != nil || days > uint64((1<<63-1)/int64(24*time.Hour)) {
			parseErr = fmt.Errorf("day duration overflows")
			return part
		}
		return strconv.FormatInt(int64(days)*int64(24*time.Hour), 10) + "ns"
	})
	if parseErr != nil {
		return 0, parseErr
	}
	return time.ParseDuration(expanded)
}

func resolveTimeoutString(node *yaml.Node, path, field string) (time.Duration, error) {
	raw, err := optionalString(node, path, field)
	if err != nil {
		return 0, err
	}
	timeout, err := resolveTimeout(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", path, err)
	}
	return timeout, nil
}

// resolveRetriesNode parses an optional integer `retries` node with the shared
// retry policy. A missing node yields the policy default.
func resolveRetriesNode(node *yaml.Node, path string) (int, error) {
	if node == nil {
		return retry.DefaultRetries, nil
	}
	if node.Kind != yaml.ScalarNode || node.ShortTag() != "!!int" {
		return 0, fmt.Errorf("%s: retries must be an integer, got %v", path, node.Value)
	}
	n, err := strconv.Atoi(node.Value)
	if err != nil {
		return 0, fmt.Errorf("%s: retries must be an integer, got %q", path, node.Value)
	}
	retries, err := retry.ResolveRetries(n)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", path, err)
	}
	return retries, nil
}

// validateWorkflowGraph enforces the graph invariants: the start step exists,
// every declared step is reachable from it, at least one terminal (succeed or
// fail) is reachable. Runtime paths may loop indefinitely.
func validateWorkflowGraph(wf *Workflow) error {
	path := fmt.Sprintf("workflow %q", wf.Name)
	byName := make(map[string]WorkflowStep, len(wf.Steps))
	for _, step := range wf.Steps {
		byName[step.Name] = step
	}
	if _, ok := byName[wf.Start]; !ok {
		return fmt.Errorf("%s: start step %q does not exist", path, wf.Start)
	}
	edges := func(step WorkflowStep) []string {
		var out []string
		switch step.Kind {
		case WorkflowStepTask:
			out = append(out, step.Next)
			if step.Catch != "" {
				out = append(out, step.Catch)
			}
		case WorkflowStepSwitch:
			for _, c := range step.Cases {
				out = append(out, c.Next)
			}
			out = append(out, step.Default)
		case WorkflowStepWait:
			out = append(out, step.Next)
		}
		return out
	}
	for _, step := range wf.Steps {
		for _, next := range edges(step) {
			if next == "" {
				return fmt.Errorf("%s: step %q has an empty transition", path, step.Name)
			}
			if _, ok := byName[next]; !ok {
				return fmt.Errorf("%s: step %q transitions to unknown step %q",
					path, step.Name, next)
			}
		}
	}

	reachable := map[string]bool{wf.Start: true}
	queue := []string{wf.Start}
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		for _, next := range edges(byName[name]) {
			if reachable[next] {
				continue
			}
			reachable[next] = true
			queue = append(queue, next)
		}
	}
	if len(reachable) != len(wf.Steps) {
		var unreachable []string
		for _, step := range wf.Steps {
			if !reachable[step.Name] {
				unreachable = append(unreachable, step.Name)
			}
		}
		sort.Strings(unreachable)
		return fmt.Errorf("%s: unreachable step(s) %s", path, quotedList(unreachable))
	}

	terminals := make(map[string]bool)
	for _, step := range wf.Steps {
		if step.Kind == WorkflowStepSucceed || step.Kind == WorkflowStepFail {
			terminals[step.Name] = true
		}
	}
	if len(terminals) == 0 {
		return fmt.Errorf("%s: at least one succeed or fail step is required", path)
	}

	return nil
}

// strictMapping decodes a YAML mapping's fields and rejects unknown or duplicate
// keys. accepted is the complete key set; the error names every unknown key and
// the accepted keys.
func strictMapping(node *yaml.Node, path string, accepted []string) (map[string]*yaml.Node, error) {
	if node == nil {
		return nil, fmt.Errorf("%s must be a mapping", path)
	}
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("%s must be a mapping", path)
	}
	allowed := make(map[string]struct{}, len(accepted))
	for _, key := range accepted {
		allowed[key] = struct{}{}
	}
	fields := make(map[string]*yaml.Node, len(node.Content)/2)
	var unknown []string
	for i := 0; i+1 < len(node.Content); i += 2 {
		key := node.Content[i]
		if key.Kind != yaml.ScalarNode || key.ShortTag() != "!!str" {
			return nil, fmt.Errorf("%s: keys must be strings", path)
		}
		name := key.Value
		if _, ok := allowed[name]; !ok {
			unknown = append(unknown, name)
			continue
		}
		if _, dup := fields[name]; dup {
			return nil, fmt.Errorf("%s: duplicate key %q", path, name)
		}
		fields[name] = node.Content[i+1]
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return nil, fmt.Errorf(
			"%s: unknown key(s) %s; accepted keys are %s",
			path, quotedList(unknown), strings.Join(accepted, ", "))
	}
	return fields, nil
}

// requiredString decodes a required string field, rejecting null, empty, and
// non-string values.
func requiredString(node *yaml.Node, path, field string) (string, error) {
	value, err := optionalString(node, path, field)
	if err != nil {
		return "", err
	}
	if value == "" {
		return "", fmt.Errorf("%s: %s is required", path, field)
	}
	return value, nil
}

// optionalString decodes an optional string field. A missing or null node is the
// empty string; any present non-string value is rejected.
func optionalString(node *yaml.Node, path, field string) (string, error) {
	if node == nil || (node.Kind == yaml.ScalarNode && node.ShortTag() == "!!null") {
		return "", nil
	}
	if node.Kind != yaml.ScalarNode || node.ShortTag() != "!!str" {
		return "", fmt.Errorf("%s: %s must be a string", path, field)
	}
	return node.Value, nil
}
