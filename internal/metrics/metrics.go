package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds all RouteSync Prometheus metrics on an isolated registry.
// Label sets are strictly bounded — never add driver_id, trip_id, or rider_id.
type Metrics struct {
	Registry *prometheus.Registry

	MatchDuration         *prometheus.HistogramVec
	MatchTotal            *prometheus.CounterVec
	ClaimFailuresTotal    *prometheus.CounterVec
	LocationUpdatesTotal  *prometheus.CounterVec
	LocationBatchSize     prometheus.Histogram
	OffersPending         prometheus.Gauge
	OfferOutcomesTotal    *prometheus.CounterVec
	WSConnections         prometheus.Gauge
	WSClosedTotal         *prometheus.CounterVec
	WSDispatchLag         prometheus.Histogram
	OutboxPending         prometheus.Gauge
	OutboxDispatchTotal   *prometheus.CounterVec
	StaleReconciledTotal  *prometheus.CounterVec
	EpochRebuildsTotal    *prometheus.CounterVec
	IdempotencyReplays    *prometheus.CounterVec
	RateLimitRejections   prometheus.Counter
	DBPoolAcquireTimeouts prometheus.Counter
	HTTPRequestsTotal     *prometheus.CounterVec
	HTTPRequestDuration   *prometheus.HistogramVec
}

// DBPoolStats holds a point-in-time snapshot of PostgreSQL connection pool counts.
type DBPoolStats struct {
	AcquiredConns int32
	IdleConns     int32
	TotalConns    int32
	MaxConns      int32
}

// New constructs and registers all canonical RouteSync metrics plus Go runtime and process collectors.
func New() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	m := &Metrics{
		Registry: reg,
		MatchDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "routesync_match_duration_seconds",
			Help:    "End-to-end match request duration in seconds.",
			Buckets: []float64{0.005, 0.01, 0.02, 0.035, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1.0},
		}, []string{"result"}),
		MatchTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "routesync_match_total",
			Help: "Total match requests by outcome.",
		}, []string{"result"}),
		ClaimFailuresTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "routesync_claim_failures_total",
			Help: "Total match claim failures by reason.",
		}, []string{"reason"}),
		LocationUpdatesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "routesync_location_updates_total",
			Help: "Total location update points by result.",
		}, []string{"result"}),
		LocationBatchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "routesync_location_batch_size",
			Help:    "Number of points per PUT /v1/drivers/location request.",
			Buckets: []float64{1, 2, 5, 10, 20, 35, 50},
		}),
		OffersPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "routesync_offers_pending",
			Help: "Current number of trips in MATCHED (offer pending) state.",
		}),
		OfferOutcomesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "routesync_offer_outcomes_total",
			Help: "Total offer lifecycle outcomes.",
		}, []string{"outcome"}),
		WSConnections: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "routesync_ws_connections",
			Help: "Current number of active WebSocket connections.",
		}),
		WSClosedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "routesync_ws_closed_total",
			Help: "Total WebSocket connections closed by close code class.",
		}, []string{"code"}),
		WSDispatchLag: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "routesync_ws_dispatch_lag_seconds",
			Help:    "Lag in seconds from trip_events.created_at to WebSocket hub enqueue.",
			Buckets: []float64{0.01, 0.025, 0.05, 0.1, 0.2, 0.35, 0.5, 1.0, 2.5, 5.0},
		}),
		OutboxPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "routesync_outbox_pending",
			Help: "Current number of undispatched trip_events rows.",
		}),
		OutboxDispatchTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "routesync_outbox_dispatch_total",
			Help: "Total outbox event dispatch attempts by result.",
		}, []string{"result"}),
		StaleReconciledTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "routesync_stale_reconciled_total",
			Help: "Total stale-driver reconciliation outcomes.",
		}, []string{"outcome"}),
		EpochRebuildsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "routesync_epoch_rebuilds_total",
			Help: "Total Redis epoch rebuilds by reason.",
		}, []string{"reason"}),
		IdempotencyReplays: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "routesync_idempotency_replays_total",
			Help: "Total idempotency key replays by HTTP status.",
		}, []string{"status"}),
		RateLimitRejections: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "routesync_ratelimit_rejections_total",
			Help: "Total per-driver location rate-limit rejections (HTTP 429).",
		}),
		DBPoolAcquireTimeouts: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "routesync_db_pool_acquire_timeouts_total",
			Help: "Total pgxpool.Acquire calls that exceeded POOL_ACQUIRE_TIMEOUT.",
		}),
		HTTPRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "routesync_http_requests_total",
			Help: "Total HTTP requests by method, route template, and status code.",
		}, []string{"method", "route", "status"}),
		HTTPRequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "routesync_http_request_duration_seconds",
			Help:    "HTTP request latency in seconds by method and route template.",
			Buckets: []float64{0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5},
		}, []string{"method", "route"}),
	}

	reg.MustRegister(
		m.MatchDuration,
		m.MatchTotal,
		m.ClaimFailuresTotal,
		m.LocationUpdatesTotal,
		m.LocationBatchSize,
		m.OffersPending,
		m.OfferOutcomesTotal,
		m.WSConnections,
		m.WSClosedTotal,
		m.WSDispatchLag,
		m.OutboxPending,
		m.OutboxDispatchTotal,
		m.StaleReconciledTotal,
		m.EpochRebuildsTotal,
		m.IdempotencyReplays,
		m.RateLimitRejections,
		m.DBPoolAcquireTimeouts,
		m.HTTPRequestsTotal,
		m.HTTPRequestDuration,
	)

	// Pre-initialize bounded label series so /metrics exposes every series immediately on boot.
	for _, r := range []string{"matched", "no_driver", "rejected_inflight", "error"} {
		m.MatchDuration.WithLabelValues(r)
		m.MatchTotal.WithLabelValues(r)
	}
	for _, reason := range []string{
		"all_busy_or_locked", "invariant_violation", "pool_timeout",
		"redis_error", "epoch_rebuilding", "load_shed", "active_rider_conflict", "error",
	} {
		m.ClaimFailuresTotal.WithLabelValues(reason)
	}
	for _, r := range []string{"accepted", "out_of_order", "rejected"} {
		m.LocationUpdatesTotal.WithLabelValues(r)
	}
	for _, o := range []string{"accepted", "declined", "timeout", "cancelled"} {
		m.OfferOutcomesTotal.WithLabelValues(o)
	}
	for _, code := range []string{"1001", "1013", "1011", "normal"} {
		m.WSClosedTotal.WithLabelValues(code)
	}
	for _, r := range []string{"dispatched", "error"} {
		m.OutboxDispatchTotal.WithLabelValues(r)
	}
	for _, o := range []string{"marked_offline", "skipped"} {
		m.StaleReconciledTotal.WithLabelValues(o)
	}
	for _, reason := range []string{"missing", "changed"} {
		m.EpochRebuildsTotal.WithLabelValues(reason)
	}
	for _, status := range []string{"201", "409", "422"} {
		m.IdempotencyReplays.WithLabelValues(status)
	}

	return m
}

// Handler returns the Prometheus HTTP scrape handler for this registry.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

// ObserveMatch records both match count and latency under the same bounded result label.
func (m *Metrics) ObserveMatch(result string, d time.Duration) {
	if m == nil {
		return
	}
	m.MatchTotal.WithLabelValues(result).Inc()
	m.MatchDuration.WithLabelValues(result).Observe(d.Seconds())
}

// IncClaimFailure increments routesync_claim_failures_total for reason.
func (m *Metrics) IncClaimFailure(reason string) {
	if m == nil {
		return
	}
	m.ClaimFailuresTotal.WithLabelValues(reason).Inc()
}

// ObserveLocationBatch records batch size and accepted/out_of_order counts.
func (m *Metrics) ObserveLocationBatch(size, accepted, outOfOrder int) {
	if m == nil {
		return
	}
	m.LocationBatchSize.Observe(float64(size))
	if accepted > 0 {
		m.LocationUpdatesTotal.WithLabelValues("accepted").Add(float64(accepted))
	}
	if outOfOrder > 0 {
		m.LocationUpdatesTotal.WithLabelValues("out_of_order").Add(float64(outOfOrder))
	}
}

// IncLocationRejected increments rejected location updates by count.
func (m *Metrics) IncLocationRejected(count int) {
	if m == nil || count <= 0 {
		return
	}
	m.LocationUpdatesTotal.WithLabelValues("rejected").Add(float64(count))
}

// IncRateLimitRejection increments routesync_ratelimit_rejections_total.
func (m *Metrics) IncRateLimitRejection() {
	if m == nil {
		return
	}
	m.RateLimitRejections.Inc()
}

// IncDBPoolAcquireTimeout increments routesync_db_pool_acquire_timeouts_total.
func (m *Metrics) IncDBPoolAcquireTimeout() {
	if m == nil {
		return
	}
	m.DBPoolAcquireTimeouts.Inc()
}

// IncEpochRebuild increments routesync_epoch_rebuilds_total for reason (missing|changed).
func (m *Metrics) IncEpochRebuild(reason string) {
	if m == nil {
		return
	}
	m.EpochRebuildsTotal.WithLabelValues(reason).Inc()
}

// IncOfferOutcome increments routesync_offer_outcomes_total for outcome.
func (m *Metrics) IncOfferOutcome(outcome string) {
	if m == nil {
		return
	}
	m.OfferOutcomesTotal.WithLabelValues(outcome).Inc()
}

// SetOffersPending updates routesync_offers_pending.
func (m *Metrics) SetOffersPending(n int) {
	if m == nil {
		return
	}
	m.OffersPending.Set(float64(n))
}

// SetWSConnections updates routesync_ws_connections.
func (m *Metrics) SetWSConnections(n int) {
	if m == nil {
		return
	}
	m.WSConnections.Set(float64(n))
}

// IncWSClosed increments routesync_ws_closed_total for code (1001|1013|1011|normal).
func (m *Metrics) IncWSClosed(code string) {
	if m == nil {
		return
	}
	m.WSClosedTotal.WithLabelValues(code).Inc()
}

// ObserveWSDispatchLag records the lag between event creation and WS enqueue.
func (m *Metrics) ObserveWSDispatchLag(d time.Duration) {
	if m == nil {
		return
	}
	if d < 0 {
		d = 0
	}
	m.WSDispatchLag.Observe(d.Seconds())
}

// SetOutboxPending updates routesync_outbox_pending.
func (m *Metrics) SetOutboxPending(n int) {
	if m == nil {
		return
	}
	m.OutboxPending.Set(float64(n))
}

// IncOutboxDispatch increments routesync_outbox_dispatch_total for result (dispatched|error).
func (m *Metrics) IncOutboxDispatch(result string) {
	if m == nil {
		return
	}
	m.OutboxDispatchTotal.WithLabelValues(result).Inc()
}

// AddStaleReconciled adds count to routesync_stale_reconciled_total for outcome.
func (m *Metrics) AddStaleReconciled(outcome string, count int64) {
	if m == nil || count <= 0 {
		return
	}
	m.StaleReconciledTotal.WithLabelValues(outcome).Add(float64(count))
}

// IncIdempotencyReplay increments routesync_idempotency_replays_total for HTTP status.
func (m *Metrics) IncIdempotencyReplay(status int) {
	if m == nil {
		return
	}
	m.IdempotencyReplays.WithLabelValues(strconv.Itoa(status)).Inc()
}

// ObserveHTTPRequest records HTTP request count and duration using bounded route templates.
func (m *Metrics) ObserveHTTPRequest(method, route string, status int, d time.Duration) {
	if m == nil {
		return
	}
	if route == "" {
		route = "unmatched"
	}
	m.HTTPRequestsTotal.WithLabelValues(method, route, strconv.Itoa(status)).Inc()
	m.HTTPRequestDuration.WithLabelValues(method, route).Observe(d.Seconds())
}

// RegisterDBPoolStats registers live Prometheus gauges for PostgreSQL pool utilization.
func (m *Metrics) RegisterDBPoolStats(statFn func() DBPoolStats) {
	if m == nil || statFn == nil {
		return
	}
	m.Registry.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "routesync_db_pool_acquired_conns",
			Help: "Currently acquired PostgreSQL pool connections.",
		}, func() float64 { return float64(statFn().AcquiredConns) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "routesync_db_pool_idle_conns",
			Help: "Currently idle PostgreSQL pool connections.",
		}, func() float64 { return float64(statFn().IdleConns) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "routesync_db_pool_total_conns",
			Help: "Total PostgreSQL pool connections.",
		}, func() float64 { return float64(statFn().TotalConns) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "routesync_db_pool_max_conns",
			Help: "Configured maximum PostgreSQL pool connections.",
		}, func() float64 { return float64(statFn().MaxConns) }),
	)
}
