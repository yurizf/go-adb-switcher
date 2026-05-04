// Package metrics owns the Prometheus collectors. Components import the
// exported counters/gauges/histograms directly. A single Init() call from
// the composition root registers them with the default registry.
//
// The metric set is documented in docs/INTERFACES.md §3.8.
package metrics

// Init wires the metric collectors. Stub for the metrics milestone; once
// prometheus/client_golang is added as a dependency the collectors will
// be declared as package-level vars.
func Init() {
	// Real implementation will:
	//   - declare counters/gauges/histograms documented in INTERFACES.md
	//   - register them with prometheus.DefaultRegisterer
	//   - leave the /metrics handler to the admin server
}
