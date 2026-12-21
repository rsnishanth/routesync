package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/rsnishanth/routesync/internal/location"
	"github.com/rsnishanth/routesync/internal/metrics"
)

// LocationIngestor executes validated driver location batches against Redis.
type LocationIngestor interface {
	IngestBatch(ctx context.Context, driverID string, points []location.Point) (location.IngestResult, error)
}

type locationHandler struct {
	logger   *slog.Logger
	ingestor LocationIngestor
	metrics  *metrics.Metrics
	maxBatch int
}

type locationPointInput struct {
	Lat *float64 `json:"lat"`
	Lng *float64 `json:"lng"`
	TS  *string  `json:"ts"`
}

func (h *locationHandler) ingest(c *gin.Context) {
	claims, ok := getClaims(c)
	if !ok || claims.Subject == "" {
		writeError(c, http.StatusUnauthorized, "UNAUTHORIZED", "missing authentication claims")
		return
	}

	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(c, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds maximum allowed size")
			return
		}
		writeError(c, http.StatusBadRequest, "INVALID_REQUEST", "failed to read request body")
		return
	}

	var raw []locationPointInput
	if err := json.Unmarshal(body, &raw); err != nil {
		writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "request body must be a JSON array of {lat, lng, ts} objects")
		return
	}

	if len(raw) == 0 {
		h.metrics.IncLocationRejected(1)
		writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "location batch must contain at least one point")
		return
	}
	if len(raw) > h.maxBatch {
		h.metrics.IncLocationRejected(len(raw))
		writeError(c, http.StatusBadRequest, "BATCH_TOO_LARGE", "location batch exceeds maximum allowed size")
		return
	}

	points := make([]location.Point, len(raw))
	for i, item := range raw {
		if item.Lat == nil || item.Lng == nil || item.TS == nil {
			h.metrics.IncLocationRejected(len(raw))
			writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "each point must include lat, lng, and ts")
			return
		}
		lat := *item.Lat
		lng := *item.Lng
		if math.IsNaN(lat) || math.IsInf(lat, 0) || lat < -90 || lat > 90 {
			h.metrics.IncLocationRejected(len(raw))
			writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "lat must be between -90 and 90")
			return
		}
		if math.IsNaN(lng) || math.IsInf(lng, 0) || lng < -180 || lng > 180 {
			h.metrics.IncLocationRejected(len(raw))
			writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "lng must be between -180 and 180")
			return
		}
		if *item.TS == "" {
			h.metrics.IncLocationRejected(len(raw))
			writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "ts must be a valid RFC 3339 timestamp")
			return
		}
		ts, parseErr := time.Parse(time.RFC3339Nano, *item.TS)
		if parseErr != nil {
			h.metrics.IncLocationRejected(len(raw))
			writeError(c, http.StatusBadRequest, "VALIDATION_ERROR", "ts must be a valid RFC 3339 timestamp")
			return
		}
		points[i] = location.Point{
			Lat: lat,
			Lng: lng,
			TS:  ts.UTC(),
		}
	}

	res, err := h.ingestor.IngestBatch(c.Request.Context(), claims.Subject, points)
	if err != nil {
		h.metrics.IncLocationRejected(len(points))
		h.logger.Error("location ingest failed",
			"request_id", getRequestID(c),
			"driver_id", claims.Subject,
			"error", err,
		)
		c.Writer.Header().Set("Retry-After", "1")
		writeError(c, http.StatusServiceUnavailable, "REDIS_UNAVAILABLE", "location store temporarily unavailable")
		return
	}

	h.metrics.ObserveLocationBatch(len(points), res.Accepted, res.DroppedOutOfOrder)
	c.JSON(http.StatusAccepted, res)
}
