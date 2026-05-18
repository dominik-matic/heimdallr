package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	Requests = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "heimdallr_requests_total",
			Help: "Total number of rate limit check requests, labeled by policy and outcome.",
		},
		[]string{"policy", "allowed"},
	)

	Duration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name: "heimdallr_check_duration_seconds",
			Help: "Duration of rate limit check operations, labeled by policy.",
			Buckets: []float64{
				0.000005, // 5µs    — very fast memory ops
				0.00002,  // 20µs
				0.0001,   // 100µs  — memory ceiling / Redis floor
				0.0005,   // 500µs
				0.001,    // 1ms    — Redis typical
				0.005,    // 5ms
				0.01,     // 10ms   — slow Redis
				0.05,     // 50ms
				0.1,      // 100ms  — degraded
				0.5,      // 500ms
				1.0,      // 1s
			},
		},
		[]string{"policy"},
	)

	NoMatch = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "heimdallr_no_match_total",
			Help: "Total number of requests that did not match any policy.",
		},
	)
)
