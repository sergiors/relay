package python

// otelPythonSpecs mirrors the Python engine's managed install set (floor
// ranges, resolved together so the four packages stay version-coupled). It is
// deliberately kept OUTSIDE the integration build tag: the telemetry
// integration harness uses it for its managed install fallback, and
// TestManagedOtelFloorRangesStayInSync checks it against the production
// engine constants in every plain unit run.
var otelPythonSpecs = []string{
	"opentelemetry-api>=1.16,<2",
	"opentelemetry-sdk>=1.16,<2",
	"opentelemetry-exporter-otlp-proto-grpc>=1.16,<2",
	"opentelemetry-exporter-otlp-proto-http>=1.16,<2",
}
