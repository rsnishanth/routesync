package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/rsnishanth/routesync/internal/auth"
	"github.com/rsnishanth/routesync/internal/config"
	"github.com/rsnishanth/routesync/internal/driver"
	"github.com/rsnishanth/routesync/internal/httpapi"
	"github.com/rsnishanth/routesync/internal/location"
	"github.com/rsnishanth/routesync/internal/metrics"
	"github.com/rsnishanth/routesync/internal/observability"
	"github.com/rsnishanth/routesync/internal/outbox"
	"github.com/rsnishanth/routesync/internal/platform/postgres"
	redisplatform "github.com/rsnishanth/routesync/internal/platform/redis"
	"github.com/rsnishanth/routesync/internal/rider"
	"github.com/rsnishanth/routesync/internal/trip"
	"github.com/rsnishanth/routesync/internal/ws"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "routesync: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	instanceID := uuid.NewString()
	logger := observability.NewLogger(os.Stdout, cfg.LogLevel, instanceID)
	m := metrics.New()

	signer, err := auth.NewHMACSigner([]byte(cfg.AuthHMACSecret), auth.DefaultTokenTTL)
	if err != nil {
		return fmt.Errorf("init auth signer: %w", err)
	}
	if cfg.AuthHMACSecretPrevious != "" {
		if _, err := signer.WithPreviousSecret([]byte(cfg.AuthHMACSecretPrevious)); err != nil {
			return fmt.Errorf("init previous auth secret: %w", err)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pgPool, err := postgres.New(ctx, postgres.Config{
		DSN:            cfg.PostgresDSN,
		MaxConns:       int32(cfg.DBMaxConns),
		MinConns:       int32(cfg.DBMinConns),
		ConnectTimeout: cfg.DBConnectTimeout,
	})
	if err != nil {
		return fmt.Errorf("connect postgres: %w", err)
	}
	defer func() {
		pgPool.Close()
		logger.Info("postgres pool closed")
	}()
	m.RegisterDBPoolStats(func() metrics.DBPoolStats {
		st := pgPool.Stat()
		return metrics.DBPoolStats{
			AcquiredConns: st.AcquiredConns(),
			IdleConns:     st.IdleConns(),
			TotalConns:    st.TotalConns(),
			MaxConns:      st.MaxConns(),
		}
	})

	redisClient, err := redisplatform.New(ctx, redisplatform.Config{
		Addr: cfg.RedisAddr,
	})
	if err != nil {
		return fmt.Errorf("connect redis: %w", err)
	}
	defer func() {
		if closeErr := redisClient.Close(); closeErr != nil {
			logger.Error("close redis client failed", "error", closeErr)
			return
		}
		logger.Info("redis client closed")
	}()

	driverStore := driver.NewPostgresStore(pgPool, cfg.DBQueryTimeout).WithAcquireTimeout(cfg.PoolAcquireTimeout, m.IncDBPoolAcquireTimeout)
	locationStore := location.NewRedisStore(redisClient, driverStore, logger, cfg.RedisOpTimeout)
	locationStore.SetMetrics(m)
	if err := locationStore.Initialize(ctx); err != nil {
		return fmt.Errorf("init location store: %w", err)
	}

	redisPinger := httpapi.PingerFunc(func(pctx context.Context) error {
		if !locationStore.Ready() {
			return errors.New("location store not initialized")
		}
		return redisClient.Ping(pctx).Err()
	})

	var bgWG sync.WaitGroup
	rateLimiter := httpapi.NewDriverRateLimiter(cfg.LocationRateLimitRPS, cfg.LocationRateLimitBurst)
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		rateLimiter.StartEviction(ctx, 5*time.Minute, 10*time.Minute)
	}()

	reconciler := location.NewReconciler(driverStore, locationStore, logger, cfg.ReconcileInterval, cfg.StaleDriverTTL)
	reconciler.SetMetrics(m)
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		reconciler.Run(ctx)
	}()

	riderStore := rider.NewPostgresStore(pgPool, cfg.DBQueryTimeout).WithAcquireTimeout(cfg.PoolAcquireTimeout, m.IncDBPoolAcquireTimeout)
	tripStore := trip.NewPostgresStore(pgPool, cfg.DBQueryTimeout).WithAcquireTimeout(cfg.PoolAcquireTimeout, m.IncDBPoolAcquireTimeout)
	tripService := trip.NewService(tripStore, locationStore, logger, trip.Config{
		MatchRadiusKM:         cfg.MatchRadiusKM,
		MatchRadiusExpandedKM: cfg.MatchRadiusExpandedKM,
		MatchCandidateCount:   cfg.MatchCandidateCount,
		StaleDriverTTL:        cfg.StaleDriverTTL,
		OfferTTL:              cfg.OfferTTL,
		MaxMatchAttempts:      cfg.MaxMatchAttempts,
		OfferReaperInterval:   cfg.OfferReaperInterval,
		IdempotencyTTL:        cfg.IdempotencyTTL,
	})
	tripService.SetMetrics(m)
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		tripService.RunReaper(ctx)
	}()
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		tripService.RunIdempotencyCleanup(ctx)
	}()

	wsTickets := ws.NewTicketStore(redisClient, cfg.WSTicketTTL, cfg.RedisOpTimeout)
	wsHub := ws.NewHub(logger, ws.ClientConfig{
		SendBuffer:   cfg.WSSendBuffer,
		PingInterval: cfg.WSPingInterval,
		PongTimeout:  cfg.WSPongTimeout,
	})
	wsHub.SetMetrics(m)
	outboxStore := outbox.NewPostgresStore(pgPool, cfg.DBQueryTimeout).WithAcquireTimeout(cfg.PoolAcquireTimeout, m.IncDBPoolAcquireTimeout)
	outboxDispatcher := outbox.NewDispatcher(outboxStore, wsHub, logger, cfg.OutboxBatch, cfg.OutboxPollInterval)
	outboxDispatcher.SetMetrics(m)
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		outboxDispatcher.Run(ctx)
	}()

	router := httpapi.NewRouter(httpapi.RouterDeps{
		Logger:             logger,
		Postgres:           pgPool,
		Redis:              redisPinger,
		Verifier:           signer,
		Drivers:            driverStore,
		Riders:             riderStore,
		Trips:              tripService,
		WSTickets:          wsTickets,
		WSHub:              wsHub,
		LocationIngestor:   locationStore,
		AvailSync:          locationStore,
		RateLimiter:        rateLimiter,
		Metrics:            m,
		LocationMaxBatch:   cfg.LocationMaxBatch,
		MaxInflightMatches: cfg.MaxInflightMatches,
		WSAllowedOrigins:   cfg.WSAllowedOrigins,
	})

	apiSrv := &http.Server{
		Addr:              cfg.HTTPAddr(),
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", m.Handler())
	metricsSrv := &http.Server{
		Addr:              cfg.MetricsAddr(),
		Handler:           metricsMux,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 2)
	go func() {
		logger.Info("http server starting", "addr", apiSrv.Addr)
		if serveErr := apiSrv.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- fmt.Errorf("api server: %w", serveErr)
		}
	}()
	go func() {
		logger.Info("metrics server starting", "addr", metricsSrv.Addr)
		if serveErr := metricsSrv.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- fmt.Errorf("metrics server: %w", serveErr)
		}
	}()

	select {
	case serveErr := <-errCh:
		return serveErr
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()

	var shutdownErr error
	if err := apiSrv.Shutdown(shutdownCtx); err != nil {
		shutdownErr = errors.Join(shutdownErr, fmt.Errorf("api server shutdown: %w", err))
	}
	if err := metricsSrv.Shutdown(shutdownCtx); err != nil {
		shutdownErr = errors.Join(shutdownErr, fmt.Errorf("metrics server shutdown: %w", err))
	}

	// Close WebSockets before waiting for background workers so clients reliably receive
	// close frame 1001 within the shutdown budget even if a background loop takes time to drain.
	if err := wsHub.CloseAll(shutdownCtx, websocket.StatusGoingAway, "server shutting down"); err != nil {
		shutdownErr = errors.Join(shutdownErr, fmt.Errorf("websocket hub shutdown: %w", err))
	}

	bgDone := make(chan struct{})
	go func() {
		bgWG.Wait()
		close(bgDone)
	}()
	select {
	case <-bgDone:
	case <-shutdownCtx.Done():
		shutdownErr = errors.Join(shutdownErr, fmt.Errorf("background workers shutdown: %w", shutdownCtx.Err()))
	}

	if shutdownErr != nil {
		return shutdownErr
	}

	logger.Info("servers stopped gracefully")
	return nil
}
