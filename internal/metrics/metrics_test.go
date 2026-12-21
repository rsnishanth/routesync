package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMetrics_AllCanonicalMetricsExposedAndNoHighCardinalityLabels(t *testing.T) {
	m := New()
	m.ObserveMatch("matched", 25*time.Millisecond)
	m.IncClaimFailure("all_busy_or_locked")
	m.ObserveLocationBatch(2, 2, 0)
	m.IncRateLimitRejection()
	m.IncDBPoolAcquireTimeout()
	m.IncEpochRebuild("missing")
	m.IncOfferOutcome("accepted")
	m.SetOffersPending(3)
	m.SetWSConnections(10)
	m.IncWSClosed("1001")
	m.ObserveWSDispatchLag(50 * time.Millisecond)
	m.SetOutboxPending(1)
	m.IncOutboxDispatch("dispatched")
	m.AddStaleReconciled("marked_offline", 2)
	m.IncIdempotencyReplay(201)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	m.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	body := rec.Body.String()

	want := []string{
		"routesync_match_duration_seconds",
		"routesync_match_total",
		"routesync_claim_failures_total",
		"routesync_location_updates_total",
		"routesync_location_batch_size",
		"routesync_offers_pending",
		"routesync_offer_outcomes_total",
		"routesync_ws_connections",
		"routesync_ws_closed_total",
		"routesync_ws_dispatch_lag_seconds",
		"routesync_outbox_pending",
		"routesync_outbox_dispatch_total",
		"routesync_stale_reconciled_total",
		"routesync_epoch_rebuilds_total",
		"routesync_idempotency_replays_total",
		"routesync_ratelimit_rejections_total",
		"routesync_db_pool_acquire_timeouts_total",
		"go_goroutines",
	}
	for _, name := range want {
		if !strings.Contains(body, name) {
			t.Errorf("expected metric %q in /metrics output", name)
		}
	}

	forbidden := []string{"driver_id=", "trip_id=", "rider_id=", "routesync_ws_dropped_ephemeral_total"}
	for _, bad := range forbidden {
		if strings.Contains(body, bad) {
			t.Errorf("forbidden label/metric %q found in /metrics output", bad)
		}
	}
}
