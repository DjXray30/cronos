package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"
)

// HealthRoute is the method-qualified ServeMux pattern for the readiness probe.
const HealthRoute = "GET /api/v1/health"

const healthPingTimeout = 2 * time.Second

// Pinger checks Datastore connectivity. *sql.DB is a Pinger.
type Pinger interface {
	PingContext(ctx context.Context) error
}

// HealthResponse is the JSON body returned by the readiness probe.
type HealthResponse struct {
	// Always present. ok (with 200) when the Datastore answered the readiness check, or unavailable
	// (with 503) when it did not.
	Status string `json:"status"`
}

// NewHealthHandler returns the HealthRoute handler. It pings the Datastore within
// healthPingTimeout. A failed ping is logged and answered with 503 rather than 500, so
// orchestrators read it as "not ready".
//
//	@Summary		Check readiness
//	@Description	Reports whether the API is ready, meaning it can reach the Datastore.
//	@Tags			health
//	@Produce		json
//	@Success		200	{object}	api.HealthResponse	"Ready: status is ok"
//	@Failure		503	{object}	api.HealthResponse	"Not ready: status is unavailable"
//	@Router			/health [get]
func NewHealthHandler(pinger Pinger, logger *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), healthPingTimeout)
		defer cancel()

		if err := pinger.PingContext(ctx); err != nil {
			logger.ErrorContext(r.Context(), "health check: datastore ping failed", "error", err)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			if encErr := json.NewEncoder(w).Encode(HealthResponse{Status: "unavailable"}); encErr != nil {
				logger.ErrorContext(r.Context(), "health check: failed to encode 503 response", "error", encErr)
			}
			return
		}

		w.Header().Set("Content-Type", "application/json")
		if encErr := json.NewEncoder(w).Encode(HealthResponse{Status: "ok"}); encErr != nil {
			logger.ErrorContext(r.Context(), "health check: failed to encode 200 response", "error", encErr)
		}
	})
}
