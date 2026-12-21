package app

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/go-co-op/gocron/v2"
	"gopkg.in/yaml.v3"

	"relay/internal/healthcheck"
	"relay/internal/retry"
)

// DefaultTimeout is applied to a rule that omits an explicit timeout.
const DefaultTimeout = 6 * time.Second

// DefaultConcurrency is the per-app concurrency applied to a template that
// omits the top-level `concurrency` key. It bounds how many invocations of THIS
// app's handlers may execute concurrently within a single Relay worker
// (the worker-global cap in MAX_CONCURRENT_INVOCATIONS is a separate, broader
// limit). A template that specifies `concurrency` must be a positive integer;
// zero, negative, or non-integer values fail validation.
const DefaultConcurrency = 2

// DefaultServicePort is the port applied to a service that omits an explicit
// `port`. It is the standard HTTP port.
const DefaultServicePort = 80

// DefaultServiceReplicas is the replica count applied to a service that omits a
// `replicas` key: Relay maintains a single long-running instance by default.
const DefaultServiceReplicas = 1

// DefaultServiceHealthcheckPath is the HTTP path probed when a service declares
// a `healthcheck` without a `path`. It is the conventional root endpoint.
const DefaultServiceHealthcheckPath = "/"

// DefaultServiceHealthcheckInterval is the delay between health probes when a
// healthcheck omits `interval`.
const DefaultServiceHealthcheckInterval = 10 * time.Second

// DefaultServiceHealthcheckTimeout is the maximum duration of one health probe
// when a healthcheck omits `timeout`.
const DefaultServiceHealthcheckTimeout = 3 * time.Second

// DefaultServiceHealthcheckRetries is the number of consecutive probe failures
// Docker tolerates before reporting a container unhealthy when a healthcheck
// omits `retries`.
const DefaultServiceHealthcheckRetries = 3

// DefaultServiceHealthcheckStartPeriod is the grace period after a container
// starts during which failed probes do not count when a healthcheck omits
// `start_period`.
const DefaultServiceHealthcheckStartPeriod = 10 * time.Second

// Service healthcheck bounds. They keep a typo from turning into a probe storm or
// an effectively unbounded startup grace period.
const (
	MinServiceHealthcheckInterval    = time.Second
	MaxServiceHealthcheckInterval    = time.Hour
	MinServiceHealthcheckTimeout     = time.Second
	MaxServiceHealthcheckTimeout     = time.Hour
	MaxServiceHealthcheckRetries     = 10
	MaxServiceHealthcheckStartPeriod = 10 * time.Minute
)

// ServiceHealthcheck is a service's optional Docker-native HTTP health probe.
// After ParseTemplate every field carries its effective value: Path defaults to
// "/", Interval/Timeout/StartPeriod are positive (StartPeriod may be zero),
// Retries is within [1, MaxServiceHealthcheckRetries], and Headers is nil or a
// validated map with an empty mapping normalized to nil.
//
// The probe is implemented with the runtime's own node/python executable, so it
// is available only for a runtime-managed `entrypoint` service. An external
// `image` service cannot assume a shell or an HTTP client inside the image, and
// is rejected at parse time instead of reporting a health state Relay cannot
// prove.
type ServiceHealthcheck struct {
	// Path is the exact HTTP path probed on 127.0.0.1:<service port>. It is used
	// verbatim; a trailing slash is significant.
	Path     string
	Interval time.Duration
	Timeout  time.Duration
	// Retries is the number of consecutive failures Docker tolerates before the
	// container is reported unhealthy.
	Retries     int
	StartPeriod time.Duration
	// Headers are optional HTTP request headers sent with every probe. Names
	// are matched case-insensitively and must be unique case-insensitively;
	// values are sent verbatim. An omitted or empty map is equivalent to no
	// headers.
	Headers map[string]string
}

// rawServiceHealthcheck is the decoded `healthcheck` mapping. Durations stay
// strings so an omitted duration is distinguishable from an explicit zero (and
// so "0" is not silently accepted as a nanosecond value).
type rawServiceHealthcheck struct {
	Path        string                       `yaml:"path"`
	Interval    string                       `yaml:"interval"`
	Timeout     string                       `yaml:"timeout"`
	Retries     any                          `yaml:"retries"`
	StartPeriod string                       `yaml:"start_period"`
	Headers     rawServiceHealthcheckHeaders `yaml:"headers"`
}

// rawServiceHealthcheckHeaders decodes the optional `headers` mapping strictly.
// It accepts only a mapping of string header names to explicit string values,
// so a null mapping, a null value, a nested mapping, a sequence, and a
// boolean/number value all fail instead of being coerced.
type rawServiceHealthcheckHeaders map[string]string

// UnmarshalYAML decodes one `headers` mapping. YAML's default map decoding
// would silently coerce scalar keys and values to strings (and a duplicate
// exact key would overwrite an earlier one), so the node tree is inspected
// directly. An omitted or empty mapping means no headers; every present value
// must be an explicit YAML string.
func (h *rawServiceHealthcheckHeaders) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind != yaml.MappingNode {
		return fmt.Errorf(
			"headers must be a mapping of header names to string values")
	}
	headers := make(map[string]string, len(value.Content)/2)
	seen := make(map[string]string, len(value.Content)/2)
	for i := 0; i+1 < len(value.Content); i += 2 {
		key := value.Content[i]
		val := value.Content[i+1]
		if key.Kind != yaml.ScalarNode || key.Tag != "!!str" {
			return fmt.Errorf("headers: header names must be strings")
		}
		lower := strings.ToLower(key.Value)
		if previous, ok := seen[lower]; ok {
			return fmt.Errorf(
				"headers: duplicate header name %q conflicts with %q "+
					"(names are case-insensitive)", key.Value, previous)
		}
		seen[lower] = key.Value
		if val.Kind != yaml.ScalarNode || val.Tag != "!!str" {
			return fmt.Errorf("headers: value for header %q must be a string", key.Value)
		}
		headers[key.Value] = val.Value
	}
	*h = headers
	return nil
}

// rawServiceHealthcheckFields is rawServiceHealthcheck without its strict
// UnmarshalYAML method, so the strict decoder can reuse the field tags.
type rawServiceHealthcheckFields rawServiceHealthcheck

// serviceHealthcheckKeys are the only keys accepted inside a service
// `healthcheck` mapping. Unknown keys are rejected instead of silently ignored:
// a misspelled `start_period` or `interval` would otherwise leave the probe
// running with Relay's defaults, which is the opposite of what the template
// asked for.
var serviceHealthcheckKeys = []string{
	"path", "interval", "timeout", "retries", "start_period", "headers",
}

// UnmarshalYAML decodes one `healthcheck` mapping strictly. yaml.v3 ignores
// unknown fields by default; for this nested mapping that would silently drop a
// mistyped probe option, so the accepted key set is validated first and the
// error names every unknown key together with the accepted ones.
func (r *rawServiceHealthcheck) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind == yaml.MappingNode {
		accepted := make(map[string]bool, len(serviceHealthcheckKeys))
		for _, key := range serviceHealthcheckKeys {
			accepted[key] = true
		}
		var unknown []string
		for i := 0; i+1 < len(value.Content); i += 2 {
			key := value.Content[i].Value
			if !accepted[key] {
				unknown = append(unknown, key)
			}
			// yaml.v3 treats a null node as an absent custom unmarshaler
			// target, so reject a present-but-null headers mapping here
			// instead of letting it resolve to the omitted value. ShortTag
			// follows an alias to its anchor, closing the
			// `headers: *nullAnchor` bypass.
			if key == "headers" &&
				value.Content[i+1].ShortTag() == "!!null" {
				return fmt.Errorf(
					"headers must be a mapping of header names to string values")
			}
		}
		if len(unknown) > 0 {
			sort.Strings(unknown)
			return fmt.Errorf(
				"healthcheck: unknown key(s) %s; accepted keys are %s",
				quotedList(unknown), strings.Join(serviceHealthcheckKeys, ", "))
		}
	}
	return value.Decode((*rawServiceHealthcheckFields)(r))
}

// quotedList renders names for an actionable error message.
func quotedList(names []string) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = fmt.Sprintf("%q", name)
	}
	return strings.Join(quoted, ", ")
}

// MaxTimeout is the upper bound on any rule's handler timeout. It is the same
// value as broker/redis.MaxRuleTimeout (kept in sync; app is a leaf package and
// the Redis adapter may import it, not the reverse). It bounds the handler's own
// wall time; Relay's bounded infrastructure preparation and container teardown
// are separate internal windows, so an invocation's persisted claim-protection
// horizon can exceed this cap by that fixed allowance.
const MaxTimeout = 15 * time.Minute

// conditionOperators are the single-key operator maps allowed as an
// alternative inside a field's condition list. Every operator takes a scalar
// operand; a field's list is OR across its alternatives, so multiple prefixes
// or thresholds are expressed as multiple single-operator alternatives rather
// than as an operand list.
var conditionOperators = map[string]struct{}{
	"prefix": {}, "suffix": {}, "exists": {},
	"gt": {}, "gte": {}, "lt": {}, "lte": {},
}

// removedConditionOperators are operator names Relay used to accept but no
// longer does. They are still recognized at parse time so an old template
// fails with a precise message instead of being silently reinterpreted as a
// nested child field (or, for a list entry, silently dropped).
var removedConditionOperators = map[string]struct{}{
	"equals": {},
}

// supportedRuntimes is the template-level runtime allowlist. It intentionally
// mirrors the runtime registry's template identifiers; app is a leaf package
// and cannot import runtime, so a runtime added there must also be added here.
var supportedRuntimes = map[string]bool{
	"python3.14": true,
	"python3.15": true,
	"nodejs24.x": true,
	"nodejs26.x": true,
}

// SecretRef is a reference to a secret. It is a distinct type from a plain
// string so a secret reference can never be confused with a literal env value:
// the two maps (Env and Secrets) are structurally different, and the compiler
// enforces it. A reference may be flat or hierarchical; String() returns it
// verbatim.
type SecretRef string

// String returns the secret reference verbatim.
func (s SecretRef) String() string { return string(s) }

// EnvVar is one literal environment variable: the env-var name and its literal
// string value. It is returned (name-ordered) by Template.EnvList.
type EnvVar struct {
	Name  string
	Value string
}

// SecretBinding is one secret binding: the env-var name it is exposed as and
// the secret reference it resolves to. It is returned (name-ordered) by
// Template.SecretList.
type SecretBinding struct {
	Name string
	Ref  SecretRef
}

// Template is a parsed template.yaml file: the runtime plus a list of event
// rules, each pairing a destination with a pattern invoked when the pattern
// matches, an optional list of cron schedules, and an optional list of
// declarative workflows.
type Template struct {
	Runtime string
	Events  []EventRule
	// Workflows lists the app's declarative workflow graphs. A workflow is
	// validated at parse time but is not executed by Phase 3; event rules and
	// schedules may name it as their destination.
	Workflows []Workflow
	// Concurrency bounds how many of this app's handler invocations may
	// execute concurrently within a single Relay worker (per-app, per
	// worker). It is always >= 1 after ParseTemplate; a Template constructed
	// without parsing (tests) may be 0, and the runner treats <=0 as
	// DefaultConcurrency.
	Concurrency int
	// Env maps an env-var name to a literal string value, injected into every
	// execution container at runtime. It is never baked into the image.
	Env map[string]string
	// Secrets maps an env-var name to a secret reference, resolved to a value
	// immediately before each execution and injected into the container at
	// runtime. The reference (never the resolved value) is part of the app's
	// configuration; the value lives outside template.yaml.
	Secrets map[string]SecretRef
	// Schedules lists the app's cron-triggered handlers. It is nil when
	// the template defines no `schedules` key. Each Schedule carries its
	// resolved timezone and timeout (never zero after ParseTemplate).
	Schedules []Schedule
	// Services lists the app's persistent long-running services. It is nil
	// when the template defines no `services` key. Port and Replicas carry their
	// resolved defaults (never zero) after ParseTemplate, and Path is
	// canonicalized (see Service.Path).
	Services []Service
	// Resources is the app's EFFECTIVE per-container resource configuration
	// (memory/cpus/pids), with defaults resolved for every omitted field. Limits
	// are per container, so an app running N concurrent invocations has N
	// containers each bounded by these values. Resources intentionally do NOT
	// participate in the app's image fingerprint: a resource-only change is
	// applied to new/rotated containers without a rebuild (see
	// ResourceLimits.Fingerprint for the separate runtime generation identity).
	Resources ResourceLimits
}

// Schedule is one cron schedule from the template's `schedules` list: its
// stable name, its destination (exactly one of handler or workflow), a
// MINUTE-granularity cron expression (verbatim), the effective IANA timezone
// (always non-nil after ParseTemplate; omitted timezones resolve to UTC), and
// the resolved per-invocation timeout and retry count (same rules as event
// rules). The expression is either the
// standard 5-field `minute hour day-of-month month day-of-week` form or a
// calendar descriptor (@hourly/@daily/@weekly/@monthly/@yearly); the 6-field
// (seconds) form and `@every` relative schedules are rejected (see
// validateCron).
//
// Name is the schedule's stable identity within the app: it keys the cron
// job, the occurrence identity, and the runner's config resolution. It is
// mandatory and unique among an app's schedules, so multiple schedules may
// legitimately share a handler (for example the same job at two different
// times) and each remains independently addressable. Event rules use their
// effective name as invocation identity; a schedule's identity is its name.
type Schedule struct {
	Name string
	// Handler is the destination handler (module.function). It is mutually
	// exclusive with Workflow.
	Handler string
	// Workflow is the destination workflow name when this schedule targets a
	// workflow instead of a handler.
	Workflow string
	Cron     string
	Location *time.Location
	Timeout  time.Duration
	// Retries is the number of additional executions attempted after the
	// initial one (0 = only the initial attempt). Schedule entries carry the
	// same semantics as EventRule.Retries: it is always within
	// [retry.MinRetries, retry.MaxRetries] after ParseTemplate; omitted
	// schedules default to retry.DefaultRetries. The total number of attempts
	// for a failing invocation is 1 + Retries.
	Retries int
}

// IsWorkflow reports whether this schedule targets a workflow rather than a
// handler.
func (s Schedule) IsWorkflow() bool { return s.Workflow != "" }

// Destination returns the destination value written to a schedule occurrence
// envelope. Schedule.Name remains the occurrence identity; callers must use the
// typed Workflow/Handler fields rather than infer the destination kind from
// this string.
func (s Schedule) Destination() string {
	if s.Workflow != "" {
		return "workflow:" + s.Workflow
	}
	return s.Handler
}

// ServiceSource names which of a service's two mutually exclusive sources is
// configured. A service declares EXACTLY ONE source, so Source() is total for a
// parsed service.
type ServiceSource string

const (
	// ServiceSourceEntrypoint is a runtime-managed application entrypoint file:
	// the app image is built by the runtime engine and its invocation
	// bootstrap entrypoint is overridden per container to run the file.
	ServiceSourceEntrypoint ServiceSource = "entrypoint"
	// ServiceSourceImage is an external image reference. Relay inspects the
	// local image and pulls it from its registry when needed; the image's own
	// ENTRYPOINT/CMD are preserved. External images are never removed by
	// Relay's image cleanup (Relay only ever cleans its relay-app-* namespace).
	ServiceSourceImage ServiceSource = "image"
)

// Service is one persistent HTTP service from the template's `services`
// list. It declares EXACTLY ONE source (entrypoint or image), the internal TCP
// port the application listens on, and the desired replica count Relay
// maintains. Port and Replicas are always effective (non-zero) after
// ParseTemplate.
//
// Name is the service's stable identity within the app: it is the
// grouping key for containers, the routing id input, and the persisted service
// key. It is mandatory and unique among an app's services. The configured
// source descriptor is deliberately NOT the identity: SourceRef (the entrypoint
// file or the external image reference) is used only for source/image and
// entry-command resolution and for comparing the desired IMPLEMENTATION, so a
// service keeps its identity (and therefore its replacement pairing) when its
// source changes, and two distinct names may reference the same source.
type Service struct {
	// Name is the service's stable identity within the app. It follows
	// the same conservative name rule as an app name
	// ([a-z0-9][a-z0-9._-]*, <= 63 chars, no trailing '.'), is mandatory, and
	// is unique among the app's services.
	Name string
	// Entrypoint is the runtime-managed entrypoint source: an application
	// entrypoint file (e.g. "service.js" or "app/main.py"), a relative path
	// inside the application directory, NOT the module.function handler form.
	Entrypoint string
	// Image is the external image source reference (e.g. "ghcr.io/acme/api:1.2"),
	// inspected locally and pulled when needed. Relay never cleans it up.
	Image string
	// Host is the optional hostname (e.g. "api.example.com") this service is
	// exposed through the routing layer; empty means an internal unrouted
	// service with no discovered route. It is generic template config (a plain
	// hostname), never a proxy-specific term. It must be a valid hostname and is
	// validated at parse time.
	Host string
	// Path is the optional URL path prefix this service is exposed under on its
	// Host (e.g. "/v2"). It is generic template config (a URL path), never a
	// proxy-specific term. Empty (omitted or explicitly "") means the service
	// is routed by host alone, exactly as before paths existed. When set, the
	// discovered route constrains the request path and strips the prefix before
	// forwarding it to the service. A configured path requires a host: path
	// without host is rejected at parse time. After ParseTemplate the value is
	// canonicalized: it starts with "/", has no trailing slash except for the
	// root "/", and contains no empty ("//") segments — a non-root value
	// therefore never has a trailing slash.
	Path     string
	Port     int
	Replicas int
	// Ephemeral lists additional writable ephemeral-volume destinations for the
	// container, beyond Relay's always-present /tmp. After ParseTemplate it is
	// nil or a canonical (sorted) list of absolute paths, each validated against
	// the narrow ephemeral-root policy (see ValidateServiceEphemeral). Relay
	// creates one anonymous Docker volume per destination; callers cannot supply
	// a volume name, driver, or mount options.
	Ephemeral []string
	// Healthcheck is the optional Docker-native HTTP health probe. It is nil
	// when the service declares no `healthcheck`; a declared probe is resolved
	// with the defaults documented on ServiceHealthcheck. It is supported only
	// for an `entrypoint` source (see ServiceHealthcheck).
	Healthcheck *ServiceHealthcheck
}

// NeedsRuntime reports whether Relay must know how to launch this template:
// any event rule, cron schedule, or workflow runs through a runtime, and any
// `entrypoint`-source service is launched by a runtime-specific command. An
// explicitly configured runtime is also honored (it is what the operator asked
// Relay to build and run through), so it always counts as needed. Only a
// template that declares NO runtime and whose only services use the `image`
// source needs none — those images carry their own ENTRYPOINT/CMD.
//
// A nil receiver reports false (a hand-built App may omit the template);
// it is the caller's responsibility to treat that as "no runtime".
func (t *Template) NeedsRuntime() bool {
	if t == nil {
		return false
	}
	if t.Runtime != "" {
		return true
	}
	if len(t.Events) > 0 || len(t.Schedules) > 0 || len(t.Workflows) > 0 {
		return true
	}
	for _, s := range t.Services {
		if s.Source() == ServiceSourceEntrypoint {
			return true
		}
	}
	return false
}

// Source reports which of the two mutually exclusive sources is configured.
// Exactly one is set after ParseTemplate.
func (s Service) Source() ServiceSource {
	if s.Image != "" {
		return ServiceSourceImage
	}
	return ServiceSourceEntrypoint
}

// SourceRef returns the configured source's descriptor: the entrypoint file or
// the external image reference. It is the value that identifies the source
// bytes; the service's stable IDENTITY is Service.Name. Callers resolve an
// image/entry-command from this and compare desired implementations with it —
// never to group or identify a service.
func (s Service) SourceRef() string {
	if s.Source() == ServiceSourceImage {
		return s.Image
	}
	return s.Entrypoint
}

// EventRule pairs a destination with a matching pattern and a resolved
// invocation timeout. Exactly one of Handler or Workflow is set after
// ParseTemplate. Timeout is always non-zero after ParseTemplate; omitted event
// rules default to DefaultTimeout.
type EventRule struct {
	// Name is the effective stable identity used for this rule's invocation state.
	Name         string
	nameExplicit bool
	Handler      string
	// Workflow is the destination workflow name when this rule targets a
	// workflow instead of a handler. It is mutually exclusive with Handler.
	Workflow string
	Pattern  Pattern
	// Timeout bounds a single invocation when this rule targets a handler. A
	// workflow destination uses the workflow's own timeout instead. It is always
	// positive and never exceeds MaxTimeout after ParseTemplate.
	Timeout time.Duration
	// Retries is the number of additional executions attempted after the
	// initial one (0 = only the initial attempt). It is always within
	// [retry.MinRetries, retry.MaxRetries] after ParseTemplate; omitted event
	// rules default to retry.DefaultRetries. The total number of attempts for a
	// failing invocation is 1 + Retries.
	Retries int
}

// IsWorkflow reports whether this rule targets a workflow rather than a handler.
func (r EventRule) IsWorkflow() bool { return r.Workflow != "" }

// Destination returns the destination value for logs and transport. It is not
// the invocation identity; use InvocationIdentity for state keys.
func (r EventRule) Destination() string {
	if r.Workflow != "" {
		return "workflow:" + r.Workflow
	}
	return r.Handler
}

// Identity returns the stable invocation identity for this event rule.
func (r EventRule) Identity() string {
	if r.Name != "" {
		return r.Name
	}
	return r.Destination()
}

// InvocationIdentity encodes the rule identity with its destination kind.
// Unnamed handler rules retain their historical handler key.
func (r EventRule) InvocationIdentity() string {
	if r.Workflow == "" && !r.nameExplicit {
		return r.Handler
	}
	kind := "handler"
	if r.Workflow != "" {
		kind = "workflow"
	}
	return fmt.Sprintf("event:%s:%d:%s", kind, len(r.Name), r.Name)
}

// Pattern maps top-level event fields to their conditions.
type Pattern map[string]FieldCondition

// Literal is one bare (operator-free) alternative of a field's condition: the
// event value must equal Value, with the matcher's type-preserving comparison
// (numeric kinds compare numerically). Every field condition is a list, so a
// literal is always an entry of that list.
type Literal struct {
	Value any
}

// FieldCondition is how one field is evaluated. Alternatives are the field's
// ordered list of value conditions (OR); Children are nested field conditions
// ANDed with each other and with the alternatives. Exactly the shapes the
// parser produces: a field is either a non-empty list of alternatives, a map of
// children, or both (a condition map never mixes alternatives and children, but
// a hand-built condition may, and the matcher honors it).
type FieldCondition struct {
	Alternatives []Alternative
	Children     map[string]FieldCondition
}

// Alternative is one value condition for a field. Exactly one of Literal,
// Operator, or Nested is meaningful: a Literal matches a value equal to Value, an
// Operator matches per the operator's semantics (prefix/suffix/exists/range), and
// Nested is a nested condition group (its children AND) resolved against the
// parent object value. Nested is produced when a nested map appears as a list
// element (`newImage: [{status: [COMPLETED]}]`).
type Alternative struct {
	Literal  *Literal
	Operator ValueMatcher
	Nested   map[string]FieldCondition
}

// ValueMatcher matches a present field value. It is implemented by the operator
// alternatives the parser produces (prefix/suffix/exists/range). A matcher is
// never consulted for an absent key. Presence-aware operators (`exists`) also
// expose MatchPresent, which the event matcher and the candidate index detect
// structurally without this package narrowing the interface.
type ValueMatcher interface {
	Match(value any) bool
}

// prefixMatcher matches string values that start with the given prefix.
// Non-string values never match.
type prefixMatcher struct {
	prefix string
}

func (m prefixMatcher) Match(value any) bool {
	s, ok := value.(string)
	if !ok {
		return false
	}
	return len(s) >= len(m.prefix) && s[:len(m.prefix)] == m.prefix
}

// suffixMatcher matches string values that end with the given suffix.
// Non-string values never match.
type suffixMatcher struct {
	suffix string
}

func (m suffixMatcher) Match(value any) bool {
	s, ok := value.(string)
	if !ok {
		return false
	}
	return len(s) >= len(m.suffix) && s[len(s)-len(m.suffix):] == m.suffix
}

// existsMatcher matches key presence only. It ignores the value entirely:
// null, false, 0, "", {}, [] all count as existing. The boolean records the
// polarity: true = key present, false = key absent.
//
// The matcher never inspects the value because the event matcher routes it
// through MatchPresent, which resolves the polarity from the presence flag alone
// — the value is irrelevant to a presence test. Match here is only reachable
// when the key is present (an absent key never reaches a value operator), so
// returning want outright yields the correct result: a present key with want=true
// matches and want=false does not.
type existsMatcher struct{ want bool }

// Match fulfills ValueMatcher. See the type comment: this is value-independent
// and is only invoked on a present key, so it returns the polarity directly.
func (m existsMatcher) Match(value any) bool { return m.want }

// MatchPresent is detected structurally by the event matcher and the candidate
// index (they assert for the MatchPresent method on an alternative's operator).
// An absent key with want=false (exists: false) matches; an absent key with
// want=true (exists: true) does not, and a present key matches exactly when want
// is true.
func (m existsMatcher) MatchPresent(present bool) bool { return present == m.want }

// comparisonKind selects how a comparisonMatcher treats its operand: either as a
// fixed numeric threshold, or as a `now()`-relative cutoff re-evaluated from the
// clock at match time.
type comparisonKind int

const (
	numericComparison comparisonKind = iota
	nowComparison
)

// comparisonMatcher implements one of the ordering operators gt/gte/lt/lte. Its
// operand list is OR: the value matches if ANY operand compares true. When the
// operand is temporal (a `now()`-relative string), the cutoff is recomputed from
// the injected clock at match time — never at template load — so the rule stays
// dynamic.
//
// Numeric operands compare numerically (via ToFloat): a numeric event value
// greater/equal/less than the threshold. A non-numeric event value never
// matches. Temporal operands require the event value to be an RFC3339 string
// and compare instants — not strings.
type comparisonMatcher struct {
	kind     comparisonKind
	op       comparisonOp
	numBound float64          // fixed numeric threshold (kind == numericComparison)
	durNow   time.Duration    // relative clock offset, signed (kind == nowComparison)
	now      func() time.Time // clock consulted at match time (kind == nowComparison)
}

// comparisonOp names the ordering operator; both numeric and temporal matching
// branch on it so the "does equality pass" rule stays in one place.
type comparisonOp int

const (
	opGt comparisonOp = iota
	opGte
	opLt
	opLte
)

func (m comparisonMatcher) pred(a, b float64) bool {
	switch m.op {
	case opGt:
		return a > b
	case opGte:
		return a >= b
	case opLt:
		return a < b
	case opLte:
		return a <= b
	default:
		return false
	}
}

// predTime applies the same ordering predicate to two instants, comparing them
// as instants (After/Before/Equal), never lexicographically.
func (m comparisonMatcher) predTime(a, b time.Time) bool {
	switch m.op {
	case opGt:
		return a.After(b)
	case opGte:
		return a.After(b) || a.Equal(b)
	case opLt:
		return a.Before(b)
	case opLte:
		return a.Before(b) || a.Equal(b)
	default:
		return false
	}
}

func (m comparisonMatcher) Match(value any) bool {
	if m.kind == nowComparison {
		// The cutoff is computed from the injected clock at this instant, then
		// compared. The clock is guaranteed non-nil for temporal matchers: it is
		// always supplied by the parse entry point, which falls back to
		// time.Now().UTC() when one is not provided. The fallback below is a
		// defensive guard only and is unreachable through the parse path.
		now := m.now
		if now == nil {
			now = time.Now().UTC
		}
		want := now().Add(m.durNow)
		s, ok := value.(string)
		if !ok {
			// Missing, null, or non-string values never match (and never panic).
			return false
		}
		inst, err := time.Parse(time.RFC3339, s)
		if err != nil {
			// A non-RFC3339 string is not a valid instant.
			return false
		}
		return m.predTime(inst, want)
	}
	af, ok := ToFloat(value)
	if !ok {
		// Non-numeric event value never matches a numeric threshold.
		return false
	}
	return m.pred(af, m.numBound)
}

// ParseTemplate builds a Template from raw YAML, validating the runtime and
// every rule's handler. It is the production entry point and uses the real wall
// clock for temporal (`now()`-relative) comparisons, computed per match at
// run time. Tests that need a pinned clock call ParseTemplateWithClock instead.
func ParseTemplate(data []byte) (*Template, error) {
	return ParseTemplateWithClock(data, time.Now().UTC)
}

// ParseTemplateWithClock is ParseTemplate with an explicit clock for `now()`
// -relative comparison operators. It is the single construction point for the
// temporal clock seam: every comparisonMatcher derives its clock from the one
// supplied here (or defaults to time.Now().UTC when nil), so temporal rules
// re-evaluate dynamically per match and never capture the parse-time instant.
// It is exported so the event-matching package can build clock-pinned templates
// in its tests without reimplementing parsing.
func ParseTemplateWithClock(data []byte, now func() time.Time) (*Template, error) {
	var document yaml.Node
	if err := yaml.Unmarshal(data, &document); err != nil {
		return nil, fmt.Errorf("parse template yaml: %w", err)
	}
	if err := validateRuleMappings(&document); err != nil {
		return nil, err
	}

	var raw struct {
		Runtime string            `yaml:"runtime"`
		Env     map[string]string `yaml:"env"`
		Secrets map[string]string `yaml:"secrets"`
		// Resources is the optional per-container memory/cpus/pids mapping.
		// Decoded into a pointer-to-struct so an omitted key (nil) is
		// distinguishable from a present-but-empty mapping, and each field is
		// `any` so a malformed value is rejected with a clear message (see
		// resolveResourceLimits).
		Resources *rawResourceLimits `yaml:"resources"`
		// Concurrency is decoded as `any` (not `*int`) so a non-integer value
		// (e.g. "abc", "1.5", true) is distinguishable from an omitted one and
		// rejected with a clear message instead of being silently truncated or
		// coerced by yaml.v3.
		Concurrency any `yaml:"concurrency"`
		// Workflows is the optional declarative workflow list. The nodes are
		// decoded strictly by parseWorkflows.
		Workflows rawWorkflows `yaml:"workflows"`
		Events    []struct {
			Name    string `yaml:"name"`
			Handler string `yaml:"handler"`
			// Workflow is the alternative destination: exactly one of Handler or
			// Workflow must be set.
			Workflow string         `yaml:"workflow"`
			Pattern  map[string]any `yaml:"pattern"`
			Timeout  *string        `yaml:"timeout"`
			// Retries is decoded as `any` (not `*int`) so a non-integer value
			// (e.g. "abc", "1.5", true) is distinguishable from an omitted one
			// and rejected with a clear message instead of being silently
			// truncated or coerced by yaml.v3.
			Retries *any `yaml:"retries"`
		} `yaml:"events"`
		Schedules []struct {
			Name    string `yaml:"name"`
			Handler string `yaml:"handler"`
			// Workflow is the alternative destination: exactly one of Handler or
			// Workflow must be set.
			Workflow string  `yaml:"workflow"`
			Cron     string  `yaml:"cron"`
			Timezone string  `yaml:"timezone"`
			Timeout  *string `yaml:"timeout"`
			// Retries is decoded as `any` (not `*int`) so a non-integer value
			// (e.g. "abc", "1.5", true) is distinguishable from an omitted one
			// and rejected with a clear message instead of being silently
			// truncated or coerced by yaml.v3.
			Retries *any `yaml:"retries"`
		} `yaml:"schedules"`
		Services []struct {
			Name       string `yaml:"name"`
			Entrypoint string `yaml:"entrypoint"`
			// Image is the optional external image source reference. Exactly one
			// of Entrypoint/Image must be set.
			Image string `yaml:"image"`
			Host  string `yaml:"host"`
			// Path is optional; empty (omitted or "") means host-only routing.
			// It is decoded as a plain string so an omitted and an explicit ""
			// are indistinguishable, matching the "empty = omitted" rule.
			Path string `yaml:"path"`
			// Port and Replicas are decoded as `any` so a non-integer value
			// (e.g. "abc", "1.5", true) is distinguishable from an omitted one
			// and rejected with a clear message (see resolveServicePort /
			// resolveServiceReplicas).
			Port     any `yaml:"port"`
			Replicas any `yaml:"replicas"`
			// Ephemeral is the optional additional-writable-path list. It stays
			// a plain string slice so a non-list or non-string entry fails the
			// YAML decode; path policy is validated below (see
			// resolveServiceEphemeral).
			Ephemeral []string `yaml:"ephemeral"`
			// Tmpfs is the removed pre-ephemeral key. It is decoded only so an
			// existing template fails with a migration error instead of silently
			// losing its writable paths to yaml.v3's ignore-unknown-fields rule.
			Tmpfs []string `yaml:"tmpfs"`
			// Healthcheck is the optional Docker-native HTTP health probe. The
			// pointer distinguishes an omitted key from a declared (possibly
			// empty, defaults-only) probe.
			Healthcheck *rawServiceHealthcheck `yaml:"healthcheck"`
		} `yaml:"services"`
	}
	if err := yaml.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("parse template yaml: %w", err)
	}

	t := &Template{Runtime: raw.Runtime}

	// Parse and validate the optional per-container resource limits. Every
	// omitted field resolves to its default; a present but malformed field is a
	// template error.
	resources, err := resolveResourceLimits(raw.Resources)
	if err != nil {
		return nil, err
	}
	t.Resources = resources

	// Parse and validate concurrency. It is optional; when non-nil it must be a
	// positive integer (see resolveConcurrency).
	concurrency, err := resolveConcurrency(raw.Concurrency)
	if err != nil {
		return nil, err
	}
	t.Concurrency = concurrency

	// Parse and validate env/secrets. Both are optional; when present, every
	// key must be a valid env-var name, every secret reference a valid secret
	// name, and no variable may be defined in both maps (a duplicate would be
	// ambiguous — which value wins?).
	if err := parseEnvSecrets(t, raw.Env, raw.Secrets); err != nil {
		return nil, err
	}

	// Parse and validate the optional declarative workflows before events and
	// schedules so their destinations can be resolved by name.
	workflows, err := parseWorkflows(raw.Workflows, now)
	if err != nil {
		return nil, err
	}
	t.Workflows = workflows
	workflowNames := make(map[string]bool, len(workflows))
	for _, wf := range workflows {
		workflowNames[wf.Name] = true
	}

	// A template must do SOMETHING: it must carry at least one event rule or at
	// least one persistent service. A template with neither is inert and almost
	// certainly a template-authoring mistake, so it is rejected rather than
	// silently loading an app that can never run. A services-only template
	// is legitimate: a persistent HTTP service does not consume events.
	if len(raw.Events) == 0 && len(raw.Services) == 0 {
		return nil, fmt.Errorf("template must contain at least one event rule or one service")
	}

	// A services-only template whose services ALL use the `image` source needs
	// no runtime at all — those images carry their own ENTRYPOINT/CMD — so
	// runtime is optional there. A mixed template (events or schedules alongside
	// services) still requires it.
	needsRuntime := len(raw.Events) > 0 || len(raw.Schedules) > 0 || len(raw.Workflows) > 0
	for _, s := range raw.Services {
		if s.Entrypoint != "" {
			needsRuntime = true
		}
	}
	if t.Runtime == "" {
		if needsRuntime {
			return nil, fmt.Errorf("runtime is required")
		}
	} else if !supportedRuntimes[t.Runtime] {
		// An explicitly configured runtime is validated even when it is not
		// strictly needed, so a typo in an otherwise image-only template is
		// still a configuration error rather than silently ignored.
		return nil, fmt.Errorf("unsupported runtime %q", t.Runtime)
	}

	// Every event rule has exactly one destination. Effective names and computed
	// invocation identities must be unique; distinct named rules may share a
	// destination and settle independently.
	seenRuleNames := make(map[string]bool, len(raw.Events))
	seenInvocationIdentities := make(map[string]bool, len(raw.Events))
	for _, ev := range raw.Events {
		if ev.Handler == "" && ev.Workflow == "" {
			return nil, fmt.Errorf("rule is missing a handler")
		}
		if ev.Handler != "" && ev.Workflow != "" {
			return nil, fmt.Errorf(
				"rule declares multiple destinations: exactly one of handler or workflow is allowed")
		}
		label := ev.Handler
		effectiveName := ev.Name
		if ev.Workflow != "" {
			if ev.Timeout != nil || ev.Retries != nil {
				return nil, fmt.Errorf(
					"rule targeting workflow %q must not specify handler options timeout or retries",
					ev.Workflow)
			}
			if err := validServiceScheduleName("workflow", ev.Workflow); err != nil {
				return nil, err
			}
			if !workflowNames[ev.Workflow] {
				return nil, fmt.Errorf("rule %q references an unknown workflow", ev.Workflow)
			}
			label = ev.Workflow
		} else if err := validateHandler(ev.Handler); err != nil {
			return nil, err
		}
		if effectiveName == "" {
			effectiveName = label
		}
		if ev.Pattern == nil {
			return nil, fmt.Errorf("rule %q is missing a pattern", label)
		}
		if ev.Name != "" {
			if err := validServiceScheduleName("event", effectiveName); err != nil {
				return nil, err
			}
		}
		if seenRuleNames[effectiveName] {
			if ev.Name == "" && ev.Workflow != "" {
				return nil, fmt.Errorf("duplicate event workflow %q", ev.Workflow)
			}
			if ev.Name == "" {
				return nil, fmt.Errorf("duplicate event handler %q", ev.Handler)
			}
			return nil, fmt.Errorf("duplicate event name %q", effectiveName)
		}
		seenRuleNames[effectiveName] = true
		ruleIdentity := EventRule{
			Name:         effectiveName,
			nameExplicit: ev.Name != "",
			Handler:      ev.Handler,
			Workflow:     ev.Workflow,
		}.InvocationIdentity()
		if seenInvocationIdentities[ruleIdentity] {
			return nil, fmt.Errorf("event rule identity collision for %q", effectiveName)
		}
		seenInvocationIdentities[ruleIdentity] = true
		timeoutValue := ""
		if ev.Timeout != nil {
			timeoutValue = *ev.Timeout
		}
		timeout, err := resolveTimeout(timeoutValue)
		if err != nil {
			return nil, fmt.Errorf("rule %q: %w", label, err)
		}
		var retryValue any
		if ev.Retries != nil {
			retryValue = *ev.Retries
		}
		retries, err := retry.ResolveRetries(retryValue)
		if err != nil {
			return nil, fmt.Errorf("rule %q: %w", label, err)
		}
		// Enforce the fixed per-pattern structural-depth and size caps on the RAW
		// pattern before it is parsed into the model or indexed (see
		// MaxPatternDepth/MaxPatternSize). This is the single enforcement point.
		if err := validatePatternLimits(ev.Pattern); err != nil {
			return nil, fmt.Errorf("rule %q: %w", label, err)
		}
		pattern := make(Pattern, len(ev.Pattern))
		for field, cond := range ev.Pattern {
			parsed, err := parseFieldCondition(field, cond, now)
			if err != nil {
				return nil, fmt.Errorf("rule %q: %w", label, err)
			}
			pattern[field] = parsed
		}
		t.Events = append(t.Events, EventRule{
			Name:         effectiveName,
			nameExplicit: ev.Name != "",
			Handler:      ev.Handler,
			Workflow:     ev.Workflow,
			Pattern:      pattern,
			Timeout:      timeout,
			Retries:      retries,
		})
	}

	// Parse and validate the optional cron schedules. Each entry requires a
	// stable NAME (the schedule identity), exactly one destination (a handler or
	// a declared workflow), and a minute-granularity cron expression (5-field or
	// calendar descriptor;
	// seconds/`@every` rejected — see validateCron). The timezone is optional
	// (defaults to UTC); the timeout follows the same rules as event rules.
	// Names must be unique within an app: the occurrence identity is
	// (app, schedule name, scheduled instant), so two schedules sharing a
	// name could not be addressed independently. Multiple schedules MAY share a
	// handler — they are distinct schedules at different times. Schedules are
	// optional — a template with events and no schedules key parses exactly as
	// before.
	seenScheduleNames := make(map[string]bool, len(raw.Schedules))
	for _, s := range raw.Schedules {
		if s.Name == "" {
			return nil, fmt.Errorf("schedule is missing a name")
		}
		if err := validServiceScheduleName("schedule", s.Name); err != nil {
			return nil, err
		}
		if seenScheduleNames[s.Name] {
			return nil, fmt.Errorf("duplicate schedule name %q: each schedule name may be declared only once per app", s.Name)
		}
		seenScheduleNames[s.Name] = true
		if s.Handler == "" && s.Workflow == "" {
			return nil, fmt.Errorf("schedule %q is missing a handler", s.Name)
		}
		if s.Handler != "" && s.Workflow != "" {
			return nil, fmt.Errorf(
				"schedule %q declares multiple destinations: exactly one of handler or workflow is allowed",
				s.Name)
		}
		if s.Workflow != "" {
			if s.Timeout != nil || s.Retries != nil {
				return nil, fmt.Errorf(
					"schedule %q targeting workflow %q must not specify handler options timeout or retries",
					s.Name, s.Workflow)
			}
			if err := validServiceScheduleName("workflow", s.Workflow); err != nil {
				return nil, err
			}
			if !workflowNames[s.Workflow] {
				return nil, fmt.Errorf(
					"schedule %q references an unknown workflow", s.Name)
			}
		} else if err := validateHandler(s.Handler); err != nil {
			return nil, fmt.Errorf("schedule %q: %w", s.Name, err)
		}
		if s.Cron == "" {
			return nil, fmt.Errorf("schedule %q: cron is required", s.Name)
		}
		// Timezone is a separate template field: an embedded TZ=/CRON_TZ=
		// prefix would silently override it, so reject the ambiguity outright.
		if strings.Contains(s.Cron, "TZ=") {
			return nil, fmt.Errorf("schedule %q: cron expression must not embed TZ=/CRON_TZ=; use the timezone field", s.Name)
		}
		loc := time.UTC
		if s.Timezone != "" {
			if s.Timezone == "Local" {
				return nil, fmt.Errorf("schedule %q: timezone %q must be an IANA location", s.Name, s.Timezone)
			}
			l, err := time.LoadLocation(s.Timezone)
			if err != nil {
				return nil, fmt.Errorf("schedule %q: invalid timezone %q: %w", s.Name, s.Timezone, err)
			}
			loc = l
		}
		timeoutValue := ""
		if s.Timeout != nil {
			timeoutValue = *s.Timeout
		}
		timeout, err := resolveTimeout(timeoutValue)
		if err != nil {
			return nil, fmt.Errorf("schedule %q: %w", s.Name, err)
		}
		var retryValue any
		if s.Retries != nil {
			retryValue = *s.Retries
		}
		retries, err := retry.ResolveRetries(retryValue)
		if err != nil {
			return nil, fmt.Errorf("schedule %q: %w", s.Name, err)
		}
		if err := validateCron(s.Cron, loc); err != nil {
			return nil, fmt.Errorf("schedule %q: invalid cron expression %q: %w", s.Name, s.Cron, err)
		}
		t.Schedules = append(t.Schedules, Schedule{
			Name:     s.Name,
			Handler:  s.Handler,
			Workflow: s.Workflow,
			Cron:     s.Cron,
			Location: loc,
			Timeout:  timeout,
			Retries:  retries,
		})
	}

	// Parse and validate the optional persistent services. Each entry requires a
	// stable NAME (the service identity) and EXACTLY ONE source: `entrypoint` (a
	// runtime-managed application entrypoint file, e.g. "service.js" or
	// "app/main.py", NOT the module.function event-handler form, so
	// validateHandler is intentionally NOT applied) or `image` (an external
	// image reference). Names must be unique within an app: the container
	// grouping, routing id, and persisted key are all derived from the name, so
	// a duplicate name could not be addressed independently. Two names MAY share
	// the same source descriptor — they are distinct services running the same
	// implementation. Port and replicas are optional with defaults
	// (DefaultServicePort / DefaultServiceReplicas). Host and path are optional
	// and independently omitted-preserving: an omitted/empty path leaves the
	// service routed by host alone, and a path without a host is rejected.
	// Services are optional — a template without the `services` key parses
	// exactly as before.
	seenServiceNames := make(map[string]bool, len(raw.Services))
	seenServiceRoutes := make(map[serviceRouteKey]string, len(raw.Services))
	for _, s := range raw.Services {
		if s.Name == "" {
			return nil, fmt.Errorf("service is missing a name")
		}
		if err := validServiceScheduleName("service", s.Name); err != nil {
			return nil, err
		}
		if seenServiceNames[s.Name] {
			return nil, fmt.Errorf("duplicate service name %q: each service name may be declared only once per app", s.Name)
		}
		seenServiceNames[s.Name] = true
		entrypoint, image := s.Entrypoint, s.Image
		set := 0
		for _, v := range []string{entrypoint, image} {
			if v != "" {
				set++
			}
		}
		if set == 0 {
			return nil, fmt.Errorf("service %q is missing a source (entrypoint or image)", s.Name)
		}
		if set > 1 {
			return nil, fmt.Errorf("service %q declares multiple sources: exactly one of entrypoint or image is allowed", s.Name)
		}
		// A source descriptor is a single whitespace-free token for every kind:
		// an entrypoint is a path and an image reference is a registry
		// reference — neither may contain whitespace.
		source := entrypoint
		if image != "" {
			source = image
		}
		if strings.ContainsAny(source, " \t\r\n") {
			return nil, fmt.Errorf("service %q: source contains whitespace", s.Name)
		}
		if image != "" {
			if err := validateServiceImage(image); err != nil {
				return nil, fmt.Errorf("service %q: %w", s.Name, err)
			}
			if s.Healthcheck != nil {
				return nil, fmt.Errorf(
					"service %q: healthcheck is not supported for an image source: Relay cannot assume a probe tool or shell inside an external image",
					s.Name)
			}
		}
		healthcheck, err := resolveServiceHealthcheck(s.Healthcheck)
		if err != nil {
			return nil, fmt.Errorf("service %q: %w", s.Name, err)
		}
		port, err := resolveServicePort(s.Port)
		if err != nil {
			return nil, fmt.Errorf("service %q: %w", s.Name, err)
		}
		replicas, err := resolveServiceReplicas(s.Replicas)
		if err != nil {
			return nil, fmt.Errorf("service %q: %w", s.Name, err)
		}
		if err := validateServiceHost(s.Host); err != nil {
			return nil, fmt.Errorf("service %q: %w", s.Name, err)
		}
		// A configured path only makes sense with a host: PathPrefix alone is
		// not an externally addressable route, and preserving the existing
		// no-host behavior (an unrouted, label-free service) requires rejecting
		// the combination rather than silently ignoring the path.
		if s.Path != "" && s.Host == "" {
			return nil, fmt.Errorf("service %q: path requires host", s.Name)
		}
		path, err := canonicalizeServicePath(s.Path)
		if err != nil {
			return nil, fmt.Errorf("service %q: %w", s.Name, err)
		}
		// A host/path pair is an externally addressable route: two services in
		// the same app claiming the same route would race for every matching
		// request, and discovery must omit both. Reject the ambiguity at parse
		// time. Host names are case-insensitive, and an empty path and the root
		// "/" are equivalent for duplicate detection.
		if s.Host != "" {
			key := normalizeServiceRoute(s.Host, path)
			if previous, ok := seenServiceRoutes[key]; ok {
				return nil, fmt.Errorf(
					"duplicate route: services %q and %q both declare host %q path %q",
					previous, s.Name, s.Host, displayServiceRoutePath(key.path))
			}
			seenServiceRoutes[key] = s.Name
		}
		// Additional ephemeral destinations are validated against the narrow
		// path policy. The runtime revalidates the same policy (and the final
		// HostConfig) before create, so a direct ServiceSpec caller cannot
		// bypass it. The removed tmpfs key fails closed rather than being
		// silently ignored.
		if s.Tmpfs != nil {
			return nil, fmt.Errorf(
				"service %q: tmpfs is no longer supported; use ephemeral for disk-backed writable paths",
				s.Name)
		}
		ephemeral, err := resolveServiceEphemeral(s.Ephemeral)
		if err != nil {
			return nil, fmt.Errorf("service %q: %w", s.Name, err)
		}
		t.Services = append(t.Services, Service{
			Name:        s.Name,
			Entrypoint:  entrypoint,
			Image:       image,
			Host:        s.Host,
			Path:        path,
			Port:        port,
			Replicas:    replicas,
			Ephemeral:   ephemeral,
			Healthcheck: healthcheck,
		})
	}
	return t, nil
}

func validateRuleMappings(document *yaml.Node) error {
	if len(document.Content) == 0 || document.Content[0].Kind != yaml.MappingNode {
		return nil
	}
	root := document.Content[0]
	for _, collection := range []struct {
		name string
		keys []string
	}{
		{"events", []string{"name", "handler", "workflow", "pattern", "timeout", "retries"}},
		{"schedules", []string{"name", "handler", "workflow", "cron", "timezone", "timeout", "retries"}},
	} {
		for i := 0; i+1 < len(root.Content); i += 2 {
			if root.Content[i].Value != collection.name {
				continue
			}
			list := root.Content[i+1]
			if list.Kind != yaml.SequenceNode {
				continue
			}
			for index, rule := range list.Content {
				if _, err := strictMapping(rule, fmt.Sprintf("%s %d", collection.name, index+1), collection.keys); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// validateCron reports whether cronExpr is a valid cron expression evaluated in
// loc, delegating parsing/validation to gocron/v2 (no Relay-specific cron
// regexes). Only MINUTE-granularity, calendar-aligned expressions are accepted:
//
//   - the standard 5-field `minute hour day-of-month month day-of-week`
//   - the calendar descriptors `@yearly`/`@annually`/`@monthly`/`@weekly`/
//     `@daily`/`@midnight`/`@hourly`
//
// Two forms are REJECTED by design:
//
//   - The 6-field (seconds) form `second minute hour day-of-month month
//     day-of-week`. gocron's task callback exposes no scheduled-due instant
//     (only the job's context), and its due time is not reachable through any
//     public API. Relay therefore cannot identify a per-second occurrence
//     deterministically across workers; stamping the callback's wall clock
//     would collapse several per-minute occurrences onto one identity and let
//     worker jitter split them, breaking cluster-wide dedup.
//   - The `@every <duration>` descriptor: it is a relative-delay schedule
//     anchored to each worker's own job start, so workers do not agree on an
//     occurrence; a sub-minute duration also cannot be identified at minute
//     granularity.
//
// A throwaway scheduler is created per validation because gocron exposes
// validation through NewJob.
func validateCron(cronExpr string, loc *time.Location) error {
	// Reject the 6-field form with a precise message; a bare gocron error would
	// only say "expected exactly 5 fields" without explaining that seconds are
	// unsupported by design. Only a real 6-field expression is singled out here;
	// any other malformed count still falls through to gocron.
	if len(strings.Fields(cronExpr)) == 6 {
		return fmt.Errorf("6-field (seconds) cron is not supported; use a 5-field minute-precision expression")
	}
	// `@every` is a relative-delay schedule (see the doc comment); calendar
	// descriptors remain valid. Match the exact descriptor form (`@every` alone
	// or `@every <duration>`), never a lookalike such as `@everyfoo`.
	if trimmed := strings.TrimSpace(cronExpr); trimmed == "@every" || strings.HasPrefix(trimmed, "@every ") {
		return fmt.Errorf("`@every` relative schedules are not supported; use a calendar cron expression")
	}
	sch, err := gocron.NewScheduler(gocron.WithLocation(loc))
	if err != nil {
		return err
	}
	defer func() { _ = sch.Shutdown() }()
	// withSeconds=false pins validation to the 5-field form (plus calendar
	// descriptors), matching the scheduler's registration exactly.
	if _, err := sch.NewJob(gocron.CronJob(cronExpr, false), gocron.NewTask(func() {})); err != nil {
		return err
	}
	return nil
}

// envVarNamePattern restricts the characters an env-var name may contain. It is
// the POSIX-ish shell variable charset: a letter or underscore first, then
// letters, digits, or underscores. This is deliberately stricter than what the
// OS would accept so a template cannot smuggle a name that a shell or a
// container runtime would interpret differently (e.g. one containing '=' or a
// path separator).
var envVarNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// reservedEnvVarNames are env-var names Relay owns; a template may never set
// them. RELAY_HANDLER carries the rule's handler identity from the platform —
// letting a template override it would let the template redefine which handler
// the runtime invokes, subverting the per-rule invocation contract.
var reservedEnvVarNames = map[string]bool{"RELAY_HANDLER": true}

// parseEnvSecrets validates and stores the template's env and secrets maps.
// Both are optional. Rules:
//   - env keys must be valid env-var names; values are literal strings (empty
//     values are allowed — flag-like variables are legitimate).
//   - secrets keys must be valid env-var names; the reference (the value) must
//     be a valid, non-empty secret reference (see ValidSecretReference).
//   - a variable may not be defined in both env and secrets.
//   - Relay-reserved variable names (RELAY_HANDLER) may not be set.
//
// All errors are value-free: they name the offending key/reference but never
// any secret value.
func parseEnvSecrets(t *Template, env, secrets map[string]string) error {
	if len(env) > 0 {
		t.Env = make(map[string]string, len(env))
		for name, value := range env {
			if err := validateEnvVarName(name); err != nil {
				return err
			}
			if reservedEnvVarNames[name] {
				return fmt.Errorf("env var %q is reserved by Relay", name)
			}
			t.Env[name] = value
		}
	}
	if len(secrets) > 0 {
		t.Secrets = make(map[string]SecretRef, len(secrets))
		for name, ref := range secrets {
			if err := validateEnvVarName(name); err != nil {
				return err
			}
			if reservedEnvVarNames[name] {
				return fmt.Errorf("secret variable %q is reserved by Relay", name)
			}
			if err := ValidSecretReference(ref); err != nil {
				return fmt.Errorf("secret reference for %q: %w", name, err)
			}
			t.Secrets[name] = SecretRef(ref)
		}
	}
	// A variable defined in both maps is ambiguous: reject it.
	for name := range t.Env {
		if _, dup := t.Secrets[name]; dup {
			return fmt.Errorf("env and secrets define the same variable %q", name)
		}
	}
	return nil
}

// validateEnvVarName reports whether name is a legal env-var name. It rejects
// empty names and anything outside the POSIX-ish charset.
func validateEnvVarName(name string) error {
	if name == "" {
		return fmt.Errorf("env var name is empty")
	}
	if !envVarNamePattern.MatchString(name) {
		return fmt.Errorf("env var name %q is invalid", name)
	}
	return nil
}

// EnvList returns the template's literal env variables as a name-ordered slice,
// so callers iterate deterministically regardless of YAML map ordering.
func (t *Template) EnvList() []EnvVar {
	if len(t.Env) == 0 {
		return nil
	}
	names := make([]string, 0, len(t.Env))
	for name := range t.Env {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]EnvVar, 0, len(names))
	for _, name := range names {
		out = append(out, EnvVar{Name: name, Value: t.Env[name]})
	}
	return out
}

// SecretList returns the template's secret bindings as a name-ordered slice, so
// callers iterate deterministically regardless of YAML map ordering.
func (t *Template) SecretList() []SecretBinding {
	if len(t.Secrets) == 0 {
		return nil
	}
	names := make([]string, 0, len(t.Secrets))
	for name := range t.Secrets {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]SecretBinding, 0, len(names))
	for _, name := range names {
		out = append(out, SecretBinding{Name: name, Ref: t.Secrets[name]})
	}
	return out
}

// resolveTimeout parses an optional rule timeout. An empty string yields the
// default; zero, negative, unparseable, or over-MaxTimeout values are rejected.
func resolveTimeout(raw string) (time.Duration, error) {
	if raw == "" {
		return DefaultTimeout, nil
	}
	timeout, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid timeout %q", raw)
	}
	if timeout <= 0 {
		return 0, fmt.Errorf("timeout %q must be positive", raw)
	}
	if timeout > MaxTimeout {
		return 0, fmt.Errorf("timeout %q exceeds max %s", raw, MaxTimeout)
	}
	return timeout, nil
}

// resolveConcurrency parses the optional per-app `concurrency` key. A nil
// value (omitted) yields the default; any non-integer value (a string, a float,
// a bool, ...), zero, or a negative integer is rejected. Concurrency must be a
// positive integer (a value of 0 does not mean "unbounded").
func resolveConcurrency(raw any) (int, error) {
	if raw == nil {
		return DefaultConcurrency, nil
	}
	n, ok := raw.(int)
	if !ok {
		return 0, fmt.Errorf("concurrency must be a positive integer, got %v", raw)
	}
	if n <= 0 {
		return 0, fmt.Errorf("concurrency must be a positive integer, got %v", raw)
	}
	return n, nil
}

// resolveServicePort parses an optional service `port`. A nil value (omitted)
// yields DefaultServicePort; any non-integer value (a string, a float, a bool,
// ...) or an integer outside [1, 65535] is rejected.
func resolveServicePort(raw any) (int, error) {
	if raw == nil {
		return DefaultServicePort, nil
	}
	n, ok := raw.(int)
	if !ok {
		return 0, fmt.Errorf("port must be an integer, got %v", raw)
	}
	if n < 1 || n > 65535 {
		return 0, fmt.Errorf("port %d must be between 1 and 65535", n)
	}
	return n, nil
}

// resolveServiceReplicas parses an optional service `replicas`. A nil value
// (omitted) yields DefaultServiceReplicas; any non-integer value (a string, a
// float, a bool, ...) or a non-positive integer is rejected.
func resolveServiceReplicas(raw any) (int, error) {
	if raw == nil {
		return DefaultServiceReplicas, nil
	}
	n, ok := raw.(int)
	if !ok {
		return 0, fmt.Errorf("replicas must be a positive integer, got %v", raw)
	}
	if n <= 0 {
		return 0, fmt.Errorf("replicas %d must be a positive integer", n)
	}
	return n, nil
}

// resolveServiceHealthcheck parses and validates an optional service
// `healthcheck`. A nil raw value (omitted key) yields nil, preserving the
// historical no-probe behavior exactly. Every present field is independently
// optional and resolves to its default. Durations accept Go duration strings
// (for example "10s", "1m", "500ms"); headers use the shared HTTP header
// validation and an empty mapping is normalized to nil.
func resolveServiceHealthcheck(raw *rawServiceHealthcheck) (*ServiceHealthcheck, error) {
	if raw == nil {
		return nil, nil
	}
	path := raw.Path
	if path == "" {
		path = DefaultServiceHealthcheckPath
	}
	path, err := validateHealthcheckPath(path)
	if err != nil {
		return nil, fmt.Errorf("healthcheck: %w", err)
	}
	interval, err := resolveHealthcheckDuration(
		"interval", raw.Interval, DefaultServiceHealthcheckInterval,
		MinServiceHealthcheckInterval, MaxServiceHealthcheckInterval)
	if err != nil {
		return nil, err
	}
	// The default probe timeout is clamped to a shorter configured interval so a
	// sub-default interval remains usable without also spelling out a timeout.
	// An explicit timeout is still required not to exceed the interval.
	timeout, err := resolveHealthcheckDuration(
		"timeout", raw.Timeout, DefaultServiceHealthcheckTimeout,
		MinServiceHealthcheckTimeout, MaxServiceHealthcheckTimeout)
	if err != nil {
		return nil, err
	}
	if raw.Timeout == "" && timeout > interval {
		timeout = interval
	}
	if timeout > interval {
		return nil, fmt.Errorf(
			"healthcheck: timeout %s must not exceed interval %s", timeout, interval)
	}
	startPeriod, err := resolveHealthcheckDuration(
		"start_period", raw.StartPeriod, DefaultServiceHealthcheckStartPeriod,
		0, MaxServiceHealthcheckStartPeriod)
	if err != nil {
		return nil, err
	}
	retries := DefaultServiceHealthcheckRetries
	if raw.Retries != nil {
		n, ok := raw.Retries.(int)
		if !ok {
			return nil, fmt.Errorf("healthcheck: retries must be an integer, got %v", raw.Retries)
		}
		if n < 1 || n > MaxServiceHealthcheckRetries {
			return nil, fmt.Errorf(
				"healthcheck: retries %d must be between 1 and %d", n, MaxServiceHealthcheckRetries)
		}
		retries = n
	}
	if err := healthcheck.ValidateHeaders(raw.Headers); err != nil {
		return nil, fmt.Errorf("healthcheck: %w", err)
	}
	headers := map[string]string(raw.Headers)
	if len(headers) == 0 {
		headers = nil
	}
	return &ServiceHealthcheck{
		Path:        path,
		Interval:    interval,
		Timeout:     timeout,
		Retries:     retries,
		StartPeriod: startPeriod,
		Headers:     headers,
	}, nil
}

// validateHealthcheckPath validates an HTTP health-probe path WITHOUT rewriting
// it. A trailing slash is significant for HTTP endpoints (/health and /health/
// can differ), so the exact accepted path is used in the Docker command and the
// desired label identity.
func validateHealthcheckPath(path string) (string, error) {
	if path == "" {
		return "", fmt.Errorf("path is empty")
	}
	if !strings.HasPrefix(path, "/") {
		return "", fmt.Errorf("path %q must start with %q", path, "/")
	}
	if strings.ContainsAny(path, " \t\r\n") {
		return "", fmt.Errorf("path %q contains whitespace", path)
	}
	if strings.ContainsAny(path, "?#\\") {
		return "", fmt.Errorf("path %q must not contain a query, fragment, or backslash", path)
	}
	if path != "/" && strings.Contains(path, "//") {
		return "", fmt.Errorf("path %q contains an empty path segment", path)
	}
	return path, nil
}

// resolveHealthcheckDuration parses one optional healthcheck duration field.
// Empty means the field was omitted, so def applies. An explicit "0s" is
// accepted only when min is zero.
func resolveHealthcheckDuration(
	field, raw string, def, min, max time.Duration,
) (time.Duration, error) {
	if raw == "" {
		return def, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("healthcheck: invalid %s %q: %w", field, raw, err)
	}
	if d < min {
		return 0, fmt.Errorf("healthcheck: %s %s must be at least %s", field, d, min)
	}
	if d > max {
		return 0, fmt.Errorf("healthcheck: %s %s must not exceed %s", field, d, max)
	}
	return d, nil
}

// serviceImagePattern is a permissive image-reference syntax check: a
// registry/repository reference with an optional tag or digest. It rejects the
// characters that would make a reference unparseable by the Docker client
// (whitespace is already rejected earlier; this additionally refuses an empty
// repository or a malformed tag separator). Full validation is left to the
// Docker client, which is the authority; this only catches obvious typos at
// template parse time.
var serviceImagePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:/-]*(@sha256:[a-fA-F0-9]{64})?$`)

// validateServiceImage validates a service `image` reference. It must be a
// non-empty container image reference (e.g. "nginx:1.27",
// "ghcr.io/acme/api@sha256:..."). The final authority is the Docker client's
// reference parser; this check rejects the obviously malformed cases early so a
// typo surfaces as a template error rather than a build-time pull failure.
func validateServiceImage(image string) error {
	if image == "" {
		return fmt.Errorf("image reference is empty")
	}
	if !serviceImagePattern.MatchString(image) {
		return fmt.Errorf("image reference %q is not a valid container image reference", image)
	}
	return nil
}

// hostnamePattern is an RFC-1123-style hostname: case-insensitive alphanumeric
// labels separated by dots, each label 1-63 chars and not hyphen-bounded.
// Validation is additionally gated on the total length (<= 253) and early
// whitespace rejection below.
var hostnamePattern = regexp.MustCompile(`^[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?(\.[a-zA-Z0-9]([a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)*$`)

// ValidateServiceHost validates the optional service `host`. Empty is valid
// (an internal unrouted service); anything else must be a valid hostname,
// because the value is handed to the routing layer verbatim, and a malformed
// host would silently never match any request.
func ValidateServiceHost(host string) error { return validateServiceHost(host) }

func validateServiceHost(host string) error {
	if host == "" {
		return nil
	}
	if len(host) > 253 {
		return fmt.Errorf("host %q exceeds the 253-character hostname limit", host)
	}
	if strings.ContainsAny(host, " \t\r\n") {
		return fmt.Errorf("host %q contains whitespace", host)
	}
	if !hostnamePattern.MatchString(host) {
		return fmt.Errorf("host %q is not a valid hostname", host)
	}
	return nil
}

// serviceRouteKey is the normalized routing identity of a service declaration.
// Host names are case-insensitive and an empty path and the root "/" are
// equivalent, so both spellings collapse to one key.
type serviceRouteKey struct {
	host string
	path string
}

// normalizeServiceRoute reduces a host/path pair to the routing identity used
// for duplicate detection. The declared host is preserved in the template; only
// the comparison key is lowercased.
func normalizeServiceRoute(host, path string) serviceRouteKey {
	return serviceRouteKey{
		host: strings.ToLower(host),
		path: normalizeServiceRoutePath(path),
	}
}

// normalizeServiceRoutePath makes an empty path and "/" equivalent for
// duplicate detection only; the template preserves the declared path so an
// explicit "/" keeps its root-prefix routing semantics. Non-root paths are
// already canonical after canonicalizeServicePath.
func normalizeServiceRoutePath(path string) string {
	if path == "/" {
		return ""
	}
	return path
}

// displayServiceRoutePath renders a normalized path for operator-facing
// messages, where the host-only route is shown as "/".
func displayServiceRoutePath(path string) string {
	if path == "" {
		return "/"
	}
	return path
}

// canonicalizeServicePath validates the optional service `path` and returns its
// canonical form. Empty is valid (host-only routing, exactly as before).
//
// A configured value must be an absolute URL path: a leading "/" is REQUIRED.
// Whitespace, a query ("?"), a fragment ("#"), and a backslash are rejected —
// each would make the PathPrefix rule ambiguous or unparseable. Empty ("//")
// segments are rejected too, so a canonical value never contains "//" (the root
// "/" is the one value that starts and ends with "/").
//
// Canonicalization is deliberately minimal and stable: a non-root value loses
// its trailing slashes ("/v2/" -> "/v2", "/v2///" -> "/v2"), while the root
// stays exactly "/". This makes "/v2" and "/v2/" the SAME configured path, so
// reconciliation does not churn containers over a cosmetic trailing slash.
func canonicalizeServicePath(path string) (string, error) {
	if path == "" {
		return "", nil
	}
	if !strings.HasPrefix(path, "/") {
		return "", fmt.Errorf("path %q must start with %q", path, "/")
	}
	if strings.ContainsAny(path, " \t\r\n") {
		return "", fmt.Errorf("path %q contains whitespace", path)
	}
	if strings.ContainsAny(path, "?#\\`") {
		return "", fmt.Errorf("path %q must not contain a query, fragment, or backslash, or a backtick", path)
	}
	canonical := strings.TrimRight(path, "/")
	if canonical == "" {
		// The input was all slashes ("/", "//", "///"): only the root is valid.
		if path != "/" {
			return "", fmt.Errorf("path %q contains an empty path segment", path)
		}
		return "/", nil
	}
	if strings.Contains(canonical, "//") {
		return "", fmt.Errorf("path %q contains an empty path segment", path)
	}
	return canonical, nil
}

// ValidateServicePath validates an optional service `path` without normalizing
// it. Empty is valid (host-only routing). A non-empty value must already be
// canonical, because persisted routing values are not silently rewritten: a
// trailing slash is reported instead of being stripped.
func ValidateServicePath(path string) error {
	canonical, err := canonicalizeServicePath(path)
	if err != nil {
		return err
	}
	if canonical != path {
		return fmt.Errorf("path %q is not canonical; use %q", path, canonical)
	}
	return nil
}

// validateHandler requires the form module.function (splitting at the last dot)
// with both parts non-empty and no whitespace.
func validateHandler(handler string) error {
	if handler == "" {
		return fmt.Errorf("handler is empty")
	}
	if strings.ContainsAny(handler, " \t\r\n") {
		return fmt.Errorf("handler %q contains whitespace", handler)
	}
	idx := strings.LastIndex(handler, ".")
	if idx < 0 {
		return fmt.Errorf("handler %q must be of the form module.function", handler)
	}
	module := handler[:idx]
	fn := handler[idx+1:]
	if module == "" {
		return fmt.Errorf("handler %q has an empty module", handler)
	}
	if fn == "" {
		return fmt.Errorf("handler %q has an empty function", handler)
	}
	return nil
}

// parseFieldCondition converts a decoded YAML node into a FieldCondition.
//
// A field's condition is an ORDERED LIST of alternatives (OR). Each element is
// one of:
//   - a bare scalar           -> an equality literal (the only literal form)
//   - a single-operator map   -> that operator: {prefix: "x"}, {gt: 10},
//     {exists: true}, ...
//   - a map of ordinary field keys -> a nested condition group (children AND)
//
// A bare map is also accepted as shorthand for a single-element nested group,
// which preserves the established nested-object syntax
// (`newImage: {status: [COMPLETED]}`). Because the old field-level operator
// map (`status: {prefix: [x]}`) is REMOVED, a map may not name an operator: an
// operator-like key at map level is rejected with a message showing the list
// form, so an old template or an operator typo never silently becomes a nested
// field. A null condition, an empty map, and an empty list are all rejected:
// FieldCondition.match treats no alternatives and no children as true, so a
// permissive parse would widen a mistake into a match-all predicate.
//
// path is the dotted field path (e.g. "newImage.cnpj") carried into errors so
// the author can locate the offending value; nested fields append their name.
//
// now is the temporal clock for `now()`-relative comparison operators, passed
// down unchanged so it is identical for the whole template.
func parseFieldCondition(path string, v any, now func() time.Time) (FieldCondition, error) {
	switch val := v.(type) {
	case []any:
		alts, err := parseAlternatives(path, val, now)
		if err != nil {
			return FieldCondition{}, err
		}
		return FieldCondition{Alternatives: alts}, nil
	case map[string]any:
		if len(val) == 0 {
			return FieldCondition{}, fmt.Errorf("%s: condition map is empty; use a non-empty condition list", path)
		}
		children, err := parseChildren(path, val, now)
		if err != nil {
			return FieldCondition{}, err
		}
		return FieldCondition{Children: children}, nil
	case nil:
		return FieldCondition{}, fmt.Errorf("%s: condition is null; a field condition must be a non-empty list or a map", path)
	default:
		// Bare scalar shorthand is intentionally NOT supported: every field
		// condition is a list. The error names the fix.
		return FieldCondition{}, fmt.Errorf("%s: condition must be a non-empty list or a map; wrap the value in a list, e.g. [%v]", path, val)
	}
}

// parseAlternatives builds the ordered OR list for a field's condition list.
func parseAlternatives(path string, list []any, now func() time.Time) ([]Alternative, error) {
	if len(list) == 0 {
		return nil, fmt.Errorf("%s: condition list is empty", path)
	}
	alts := make([]Alternative, 0, len(list))
	for _, entry := range list {
		alt, err := parseAlternative(path, entry, now)
		if err != nil {
			return nil, err
		}
		alts = append(alts, alt)
	}
	return alts, nil
}

// parseAlternative converts one list element into an Alternative. A single-key
// map naming a known operator is that operator; a map containing an
// operator-like key is rejected (an unknown operator, a removed operator, or an
// operator map with several keys); any other map is a nested condition group.
func parseAlternative(path string, entry any, now func() time.Time) (Alternative, error) {
	if m, ok := entry.(map[string]any); ok {
		if len(m) == 0 {
			return Alternative{}, fmt.Errorf("%s: condition map is empty; use a non-empty nested condition or an operator", path)
		}
		if len(m) == 1 {
			for key, operand := range m {
				if known, removed := conditionOperator(key); known {
					op, err := parseOperatorAlternative(path, key, operand, now)
					if err != nil {
						return Alternative{}, err
					}
					return Alternative{Operator: op}, nil
				} else if removed {
					return Alternative{}, fmt.Errorf("%s: %q is no longer a condition operator; use a bare literal instead, e.g. [%q]", path, key, key)
				}
			}
		}
		for key := range m {
			if _, removed := conditionOperator(key); removed {
				return Alternative{}, fmt.Errorf("%s: %q is no longer a condition operator; use a bare literal instead, e.g. [%q]", path, key, key)
			}
			if looksLikeConditionOperator(key) {
				return Alternative{}, fmt.Errorf("%s: unknown condition operator %q", path, key)
			}
		}
		children, err := parseChildren(path, m, now)
		if err != nil {
			return Alternative{}, err
		}
		return Alternative{Nested: children}, nil
	}
	return Alternative{Literal: &Literal{Value: entry}}, nil
}

// parseChildren parses a map of nested field conditions, rejecting any
// operator-like key: operators belong inside a condition list, never a nested
// condition map.
func parseChildren(path string, m map[string]any, now func() time.Time) (map[string]FieldCondition, error) {
	children := make(map[string]FieldCondition, len(m))
	for field, child := range m {
		if known, removed := conditionOperator(field); removed {
			return nil, fmt.Errorf("%s: %q is no longer a condition operator; use a bare literal instead, e.g. [%q]", path, field, field)
		} else if known {
			return nil, fmt.Errorf("%s: %q is a condition operator and cannot be a nested field; put it in the field's condition list, e.g. [{%q: ...}]", path, field, field)
		}
		if looksLikeConditionOperator(field) {
			return nil, fmt.Errorf("%s: unknown condition operator %q", path, field)
		}
		childCond, err := parseFieldCondition(path+"."+field, child, now)
		if err != nil {
			return nil, err
		}
		children[field] = childCond
	}
	return children, nil
}

// parseOperatorAlternative validates and builds one operator alternative. Each
// operator takes a single scalar operand; the OR across values is expressed as
// multiple alternatives in the field's list, not as an operand list.
func parseOperatorAlternative(path, key string, operand any, now func() time.Time) (ValueMatcher, error) {
	switch key {
	case "prefix", "suffix":
		s, ok := operand.(string)
		if !ok {
			return nil, fmt.Errorf("%s: %s operand must be a string, got %v", path, key, operand)
		}
		if key == "prefix" {
			return prefixMatcher{prefix: s}, nil
		}
		return suffixMatcher{suffix: s}, nil
	case "exists":
		want, ok := operand.(bool)
		if !ok {
			// yaml.v3 decodes YAML booleans into Go bool, so any non-bool here is
			// a "true", 1, 1.5, null, list, or similar — none is a valid polarity.
			return nil, fmt.Errorf("%s: exists must be a boolean, got %v", path, operand)
		}
		return existsMatcher{want: want}, nil
	default:
		op, ok := comparisonOps[key]
		if !ok {
			// Unreachable: the caller only passes known operator keys.
			return nil, fmt.Errorf("%s: unknown condition operator %q", path, key)
		}
		return buildComparison(key, op, operand, path, now)
	}
}

// comparisonOps maps an ordering operator key to its comparisonOp.
var comparisonOps = map[string]comparisonOp{
	"gt": opGt, "gte": opGte, "lt": opLt, "lte": opLte,
}

// conditionOperator reports whether key names a single-key condition operator
// (known) or a removed operator (removed). The two cases are distinguished so a
// removed operator gets a precise message rather than an "unknown operator" one.
func conditionOperator(key string) (known, removed bool) {
	if _, ok := removedConditionOperators[key]; ok {
		return false, true
	}
	_, ok := conditionOperators[key]
	return ok, false
}

// IsNumeric reports whether the value is a numeric kind. It is part of the
// model's comparison semantics: the event matcher (internal/event) uses it to
// decide whether two decoded values compare numerically rather than structurally.
func IsNumeric(v any) bool {
	switch v.(type) {
	case int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64:
		return true
	default:
		return false
	}
}

// ToFloat converts any numeric kind to float64. It is exported so the event
// matcher compares and keys numeric values exactly the way template parsing
// stores numeric comparison operands.
func ToFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case int:
		return float64(n), true
	case int8:
		return float64(n), true
	case int16:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint8:
		return float64(n), true
	case uint16:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		return float64(n), true
	case float32:
		return float64(n), true
	case float64:
		return n, true
	default:
		return 0, false
	}
}

// buildComparison converts a gt/gte/lt/lte operand into one comparisonMatcher.
// The operand must be a single value: a number (any numeric kind — compared
// numerically) or a `now()`-relative expression string (validated with
// parseNowOperand). Anything else — a list, null, a bool, a map, a plain
// non-now string such as "hello", or a literal RFC3339 timestamp — is rejected
// rather than silently ignored. A literal timestamp string is NOT treated as a
// date; only the exact `now()`/`now()±duration` syntax triggers temporal
// comparison. Multiple values are expressed as several alternatives in the
// field's condition list, which match ORs.
func buildComparison(key string, op comparisonOp, raw any, path string, now func() time.Time) (ValueMatcher, error) {
	switch bound := raw.(type) {
	case string:
		// The ONLY strings allowed are valid `now()`/`now()±duration`
		// expressions. Anything else — a literal timestamp, "hello", "abc", or
		// the removed bare `now` syntax — is rejected rather than silently
		// never-matching. Validation is pure syntax: it records only the
		// relative offset and never consults a clock.
		offset, temporal, err := parseNowOperand(bound)
		if err != nil {
			return nil, fmt.Errorf("%s: %s: %w", path, key, err)
		}
		if !temporal {
			return nil, fmt.Errorf(`%s: %s operand must be a number or a "now()" / "now()±duration" expression, got %q`,
				path, key, bound)
		}
		// The clock is stored so the cutoff is computed from it at match time;
		// the relative duration's sign is already baked in, so now.Add(durNow)
		// shifts the cutoff correctly (now()-5m -> cutoff 5 minutes in the past).
		return comparisonMatcher{kind: nowComparison, op: op, durNow: offset, now: now}, nil
	case nil:
		return nil, fmt.Errorf(`%s: %s operand must be a number or a "now()" / "now()±duration" expression, got null`,
			path, key)
	default:
		if !IsNumeric(bound) {
			return nil, fmt.Errorf(`%s: %s operand must be a number or a "now()" / "now()±duration" expression, got %v`,
				path, key, bound)
		}
		f, _ := ToFloat(bound)
		return comparisonMatcher{kind: numericComparison, op: op, numBound: f}, nil
	}
}

// looksLikeConditionOperator distinguishes a typo in an operator from a
// legitimate nested-field name. All supported operators (and the removed
// `equals`) and their common prefix misspellings use lower-case operator-like
// identifiers; ordinary event field names remain valid nested children.
func looksLikeConditionOperator(key string) bool {
	if known, removed := conditionOperator(key); known || removed {
		return false
	}
	for op := range conditionOperators {
		if strings.HasPrefix(op, key) || strings.HasPrefix(key, op) || editDistanceAtMostOne(key, op) {
			return true
		}
	}
	for op := range removedConditionOperators {
		if strings.HasPrefix(op, key) || strings.HasPrefix(key, op) || editDistanceAtMostOne(key, op) {
			return true
		}
	}
	return false
}

// editDistanceAtMostOne identifies a likely typo of an operator without
// claiming arbitrary nested event fields (for example "status") as unknown
// operators. Operator-like keys one insertion, deletion, or substitution away
// from a supported name are treated as typos and rejected.
func editDistanceAtMostOne(a, b string) bool {
	if a == b {
		return true
	}
	if len(a)-len(b) > 1 || len(b)-len(a) > 1 {
		return false
	}
	i, j, edits := 0, 0, 0
	for i < len(a) && j < len(b) {
		if a[i] == b[j] {
			i++
			j++
			continue
		}
		edits++
		if edits > 1 {
			return false
		}
		switch {
		case len(a) > len(b):
			i++
		case len(b) > len(a):
			j++
		default:
			i++
			j++
		}
	}
	if i < len(a) || j < len(b) {
		edits++
	}
	return edits <= 1
}

// parseNowOperand interprets a comparison operand string as either a plain
// string (returns (0, false, nil)) or a `now()`-relative expression. It is a
// pure syntax app and never consults a clock: it validates the `now()`
// syntax and records only the RELATIVE offset, with the sign baked in.
// Computing the actual cutoff (clock().Add(offset)) is deferred to match time
// via comparisonMatcher.
//
// Accepted forms (no whitespace anywhere):
//
//	"now()"     -> (0, true) — zero offset; cutoff = clock()
//	"now()±DUR" -> (±DUR, true), where DUR is a non-empty time.ParseDuration
//	                            and the sign is baked in (e.g. "now()-5m" -> -5m)
//
// Everything else is "not a temporal operand":
//
//	"hello", "now", "now-5m", "NOW()", "2026-09-12T10:00:00Z" -> (0, false, nil)
//
// Note: the removed bare `now`/`now±duration` syntax (without the parentheses)
// no longer parses as temporal — it falls into the "not a temporal operand"
// branch above. The caller (buildComparison) rejects it as a non-number,
// non-`now()` string, so `gt: "now-5m"` is a parse-time validation error rather
// than a rule that silently never matches or is interpreted as a date.
//
// Malformed expressions that look like a `now()` operand are an error rather
// than silently non-temporal, so a typo is caught at parse time instead of
// becoming a rule that never matches:
//
//	"now()-"   -> error ("-" followed by nothing)
//	"now()+"   -> error
//	"now()-foo" -> error (duration "foo" fails ParseDuration)
//	"now() - 5m" -> error (the expression must have no interior whitespace)
//	"now()--5m" -> error (a sign directly after the leading sign is not a valid
//	                      duration; now()--5m would otherwise silently mean
//	                      now()+5m)
//	"now()5m"  -> error (a duration must be preceded by '+' or '-')
//	"now() "   -> error (trailing whitespace is not a valid duration)
func parseNowOperand(value string) (time.Duration, bool, error) {
	if value == "now()" {
		return 0, true, nil
	}
	if !strings.HasPrefix(value, "now()") {
		return 0, false, nil
	}
	// Only "+" or "-" may follow "now()"; anything else (a space, a letter) is
	// malformed. value[5:] keeps the sign as part of the duration text so the
	// minus of now()-5m and plus of now()+5m survive: ParseDuration("-5m") =
	// -5m, ParseDuration("+5m") = 5m. A bare "-"/"+", and the double-sign typo
	// now()--5m ("--5m"), all fail ParseDuration and are rejected rather than
	// silently mis-arithmetic.
	if len(value) < 6 || (value[5] != '+' && value[5] != '-') {
		return 0, true, fmt.Errorf("invalid now() expression %q: expected %q or %q followed by a duration",
			value, "now()", "now()±duration")
	}
	offset, err := time.ParseDuration(value[5:])
	if err != nil {
		return 0, true, fmt.Errorf("invalid now() expression %q: %w", value, err)
	}
	return offset, true, nil
}
