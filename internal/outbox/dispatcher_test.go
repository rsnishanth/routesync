package outbox_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/auth"
	"github.com/rsnishanth/routesync/internal/outbox"
	"github.com/rsnishanth/routesync/internal/ws"
)

func TestResolveDriverRecipient_Fallbacks(t *testing.T) {
	declined := uuid.New()
	timedOut := uuid.New()
	released := uuid.New()
	newAssigned := uuid.New()

	cases := []struct {
		name    string
		ev      outbox.EventRow
		wantID  uuid.UUID
		wantNil bool
	}{
		{
			name: "decline fallback when trips.driver_id is nil",
			ev: outbox.EventRow{
				ToStatus: "REQUESTED",
				Payload:  json.RawMessage(`{"declined_driver_id":"` + declined.String() + `"}`),
			},
			wantID: declined,
		},
		{
			name: "timeout fallback even when trips.driver_id was reassigned",
			ev: outbox.EventRow{
				ToStatus:     "REQUESTED",
				TripDriverID: &newAssigned,
				Payload:      json.RawMessage(`{"timed_out_driver_id":"` + timedOut.String() + `"}`),
			},
			wantID: timedOut,
		},
		{
			name: "cancel released fallback when trips.driver_id is nil",
			ev: outbox.EventRow{
				ToStatus: "CANCELLED",
				Payload:  json.RawMessage(`{"released_driver_id":"` + released.String() + `"}`),
			},
			wantID: released,
		},
		{
			name: "trips.driver_id used when payload empty",
			ev: outbox.EventRow{
				ToStatus:     "ACCEPTED",
				TripDriverID: &newAssigned,
			},
			wantID: newAssigned,
		},
		{
			name: "nil when no driver anywhere",
			ev: outbox.EventRow{
				ToStatus: "NO_DRIVER_FOUND",
				Payload:  json.RawMessage(`{}`),
			},
			wantNil: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := outbox.ResolveDriverRecipient(tc.ev)
			if tc.wantNil {
				if got != nil {
					t.Fatalf("expected nil, got %s", *got)
				}
				return
			}
			if got == nil || *got != tc.wantID {
				t.Fatalf("expected %s, got %v", tc.wantID, got)
			}
		})
	}
}

type fakeOutboxStore struct {
	events []outbox.EventRow
	marked []int64
}

func (f *fakeOutboxStore) ListUndispatched(context.Context, int) ([]outbox.EventRow, error) {
	return f.events, nil
}
func (f *fakeOutboxStore) MarkDispatched(_ context.Context, id int64) (bool, error) {
	f.marked = append(f.marked, id)
	return true, nil
}

type fakeHubSender struct {
	sent    map[ws.UserKey]json.RawMessage
	results map[ws.UserKey][2]bool
}

func (f *fakeHubSender) Send(key ws.UserKey, payload []byte) (bool, bool) {
	if f.sent == nil {
		f.sent = make(map[ws.UserKey]json.RawMessage)
	}
	f.sent[key] = append([]byte(nil), payload...)
	if r, ok := f.results[key]; ok {
		return r[0], r[1]
	}
	return false, true
}

func TestDispatcher_RoleScopedFieldsAndOptionC(t *testing.T) {
	riderID := uuid.New()
	driverID := uuid.New()
	tripID := uuid.New()
	dist := 420
	dropLat, dropLng := 12.98, 77.60
	exp := time.Now().UTC().Add(30 * time.Second).Truncate(time.Second)
	reason := "changed mind"

	ev := outbox.EventRow{
		ID:              1,
		TripID:          tripID,
		TripVersion:     2,
		ToStatus:        "MATCHED",
		CreatedAt:       time.Now().UTC(),
		RiderID:         riderID,
		TripDriverID:    &driverID,
		PickupLat:       12.9716,
		PickupLng:       77.5946,
		DropoffLat:      &dropLat,
		DropoffLng:      &dropLng,
		PickupDistanceM: &dist,
		OfferExpiresAt:  &exp,
		CancelReason:    &reason,
	}

	riderKey := ws.UserKey{Role: auth.RoleRider, ID: riderID}
	driverKey := ws.UserKey{Role: auth.RoleDriver, ID: driverID}

	t.Run("role-scoped fields exclude forbidden keys", func(t *testing.T) {
		store := &fakeOutboxStore{events: []outbox.EventRow{ev}}
		hub := &fakeHubSender{
			results: map[ws.UserKey][2]bool{
				riderKey:  {true, true},
				driverKey: {true, true},
			},
		}
		d := outbox.NewDispatcher(store, hub, nil, 100, 200*time.Millisecond)
		marked, err := d.DispatchOnce(context.Background())
		if err != nil || marked != 1 {
			t.Fatalf("expected marked=1 err=nil, got marked=%d err=%v", marked, err)
		}

		var rm, dm map[string]any
		_ = json.Unmarshal(hub.sent[riderKey], &rm)
		_ = json.Unmarshal(hub.sent[driverKey], &dm)

		for _, forbidden := range []string{"pickup_lat", "pickup_lng", "dropoff_lat", "dropoff_lng", "excluded_driver_ids", "idempotency_key", "match_attempts"} {
			if _, exists := rm[forbidden]; exists {
				t.Errorf("rider event must not contain %q: %s", forbidden, hub.sent[riderKey])
			}
		}
		if rm["type"] != "trip.event" || rm["status"] != "MATCHED" || rm["driver_id"] != driverID.String() {
			t.Errorf("unexpected rider event fields: %s", hub.sent[riderKey])
		}

		for _, forbidden := range []string{"rider_id", "excluded_driver_ids", "idempotency_key", "cancel_reason"} {
			if _, exists := dm[forbidden]; exists {
				t.Errorf("driver event must not contain %q: %s", forbidden, hub.sent[driverKey])
			}
		}
		if dm["type"] != "trip.event" || dm["status"] != "MATCHED" || dm["pickup_lat"] != 12.9716 || dm["pickup_lng"] != 77.5946 {
			t.Errorf("unexpected driver event fields: %s", hub.sent[driverKey])
		}
	})

	t.Run("offline recipients still marked dispatched under Option C", func(t *testing.T) {
		store := &fakeOutboxStore{events: []outbox.EventRow{ev}}
		hub := &fakeHubSender{results: map[ws.UserKey][2]bool{}}
		d := outbox.NewDispatcher(store, hub, nil, 100, 200*time.Millisecond)
		marked, err := d.DispatchOnce(context.Background())
		if err != nil || marked != 1 {
			t.Fatalf("expected offline event marked=1, got marked=%d err=%v", marked, err)
		}
	})

	t.Run("failed enqueue to live recipient leaves unmarked on current tick", func(t *testing.T) {
		store := &fakeOutboxStore{events: []outbox.EventRow{ev}}
		hub := &fakeHubSender{
			results: map[ws.UserKey][2]bool{
				riderKey:  {true, false}, // buffer full -> 1013
				driverKey: {true, true},
			},
		}
		d := outbox.NewDispatcher(store, hub, nil, 100, 200*time.Millisecond)
		marked, err := d.DispatchOnce(context.Background())
		if err != nil || marked != 0 {
			t.Fatalf("expected marked=0 on failed live enqueue, got marked=%d err=%v", marked, err)
		}
	})
}

type fakeBatchOutboxStore struct {
	events      []outbox.EventRow
	batchCalls  int
	markedBatch []int64
}

func (f *fakeBatchOutboxStore) ListUndispatched(context.Context, int) ([]outbox.EventRow, error) {
	return f.events, nil
}
func (f *fakeBatchOutboxStore) MarkDispatched(context.Context, int64) (bool, error) {
	return true, nil
}
func (f *fakeBatchOutboxStore) MarkDispatchedBatch(_ context.Context, ids []int64) (int64, error) {
	f.batchCalls++
	f.markedBatch = append(f.markedBatch, ids...)
	return int64(len(ids)), nil
}

func TestDispatcher_EventTimeSnapshotAndBatchMark(t *testing.T) {
	riderID := uuid.New()
	firstDriver := uuid.New()
	secondDriver := uuid.New()
	tripID := uuid.New()
	liveDist := 999
	snapExp := time.Date(2026, 12, 21, 15, 0, 0, 0, time.UTC)

	ev1 := outbox.EventRow{
		ID:              10,
		TripID:          tripID,
		TripVersion:     1,
		ToStatus:        "MATCHED",
		CreatedAt:       time.Now().UTC(),
		RiderID:         riderID,
		TripDriverID:    &secondDriver, // live trips row already moved on
		PickupDistanceM: &liveDist,
		OfferExpiresAt:  nil, // live trips row already cleared after ACCEPT
		Payload:         json.RawMessage(`{"driver_id":"` + firstDriver.String() + `","pickup_distance_m":320,"offer_expires_at":"2026-12-21T15:00:00Z"}`),
	}
	ev2 := outbox.EventRow{
		ID:           11,
		TripID:       tripID,
		TripVersion:  2,
		ToStatus:     "ACCEPTED",
		CreatedAt:    time.Now().UTC(),
		RiderID:      riderID,
		TripDriverID: &secondDriver,
	}

	store := &fakeBatchOutboxStore{events: []outbox.EventRow{ev1, ev2}}
	hub := &fakeHubSender{
		results: map[ws.UserKey][2]bool{
			{Role: auth.RoleRider, ID: riderID}:      {true, true},
			{Role: auth.RoleDriver, ID: firstDriver}: {true, true},
		},
	}

	d := outbox.NewDispatcher(store, hub, nil, 100, 200*time.Millisecond)
	marked, err := d.DispatchOnce(context.Background())
	if err != nil || marked != 2 {
		t.Fatalf("expected marked=2 err=nil, got marked=%d err=%v", marked, err)
	}
	if store.batchCalls != 1 || len(store.markedBatch) != 2 {
		t.Fatalf("expected 1 batch mark call for 2 IDs, got calls=%d ids=%v", store.batchCalls, store.markedBatch)
	}

	var dm outbox.DriverEvent
	if err := json.Unmarshal(hub.sent[ws.UserKey{Role: auth.RoleDriver, ID: firstDriver}], &dm); err != nil {
		t.Fatalf("unmarshal driver event: %v", err)
	}
	if dm.PickupDistanceM == nil || *dm.PickupDistanceM != 320 {
		t.Fatalf("expected snapshot pickup_distance_m=320, got %v", dm.PickupDistanceM)
	}
	if dm.OfferExpiresAt == nil || !dm.OfferExpiresAt.Equal(snapExp) {
		t.Fatalf("expected snapshot offer_expires_at=%v, got %v", snapExp, dm.OfferExpiresAt)
	}
}
