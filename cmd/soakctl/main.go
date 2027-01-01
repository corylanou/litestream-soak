package main

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/corylanou/litestream-soak/internal/flyapi"
	"github.com/corylanou/litestream-soak/internal/model"
	"github.com/corylanou/litestream-soak/internal/orchestrator"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	shutdownTimeout               = 30 * time.Second
	defaultRequestTimeout         = 2 * time.Minute
	sourceTeardownTimeout         = 30 * time.Minute
	sourceTeardownResponseGrace   = time.Minute
	sourceTeardownRequestPath     = "/api/admin/teardown-source"
	requestTimeoutResponse        = "request timed out\n"
	sourceTeardownTimeoutResponse = `{
  "error": "source teardown exceeded its operation budget",
  "retryable": true,
  "next_action": "Query worker status and events to identify reclaimed workers, then retry the same request; already stopped workers will be skipped."
}
`
)

type shutdowner interface {
	Shutdown(context.Context) error
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	workerAppName := envOrDefault("WORKER_APP_NAME", "litestream-soak")
	flyToken := os.Getenv("FLY_API_TOKEN")
	if flyToken == "" {
		slog.Error("FLY_API_TOKEN is required")
		os.Exit(1)
	}
	workerToken := strings.TrimSpace(os.Getenv("SOAK_WORKER_TOKEN"))
	if workerToken == "" {
		slog.Error("SOAK_WORKER_TOKEN is required")
		os.Exit(1)
	}
	platformLogToken := envOrDefault("SOAK_PLATFORM_LOG_TOKEN", flyToken)

	dbPath := envOrDefault("DB_PATH", "/data/soakctl.db")
	s3Bucket := envOrDefault("S3_BUCKET", os.Getenv("BUCKET_NAME"))
	s3Endpoint := envOrDefault("S3_ENDPOINT", os.Getenv("AWS_ENDPOINT_URL_S3"))
	s3AccessKey := os.Getenv("AWS_ACCESS_KEY_ID")
	s3SecretKey := os.Getenv("AWS_SECRET_ACCESS_KEY")
	s3Region := os.Getenv("AWS_REGION")
	controlBaseURL := envOrDefault("CONTROL_BASE_URL", "https://litestream-soak-ctl.fly.dev")
	alertWebhookURL := os.Getenv("SOAK_ALERT_WEBHOOK_URL")
	alertWebhookToken := os.Getenv("SOAK_ALERT_WEBHOOK_BEARER_TOKEN")
	adminBearerToken := os.Getenv("SOAK_ADMIN_BEARER_TOKEN")
	adminBasicFallbackEnabled := envOrDefault("SOAK_ADMIN_BASIC_FALLBACK_ENABLED", "false") == "true"
	basicAuthUsername := os.Getenv("SOAK_BASIC_AUTH_USERNAME")
	basicAuthPassword := os.Getenv("SOAK_BASIC_AUTH_PASSWORD")
	fleetEnabled := envOrDefault("SOAK_MAIN_FLEET_ENABLED", "false") == "true"
	dormancyEnabled := envOrDefault("SOAK_DORMANCY_ENABLED", "false") == "true"
	dormancyThreshold := durationEnvOrDefault("SOAK_DORMANCY_THRESHOLD", 24*time.Hour)
	dormancyInterval := durationEnvOrDefault("SOAK_DORMANCY_CHECK_INTERVAL", 10*time.Minute)
	dormancyMinFailures := intEnvOrDefault("SOAK_DORMANCY_MIN_FAILURES", 3)
	dormantFleetAlertPolicy := dormantFleetAlertPolicyFromEnv()
	successTeardownEnabled := envOrDefault("SOAK_SUCCESS_TEARDOWN_ENABLED", "false") == "true"
	successTeardownThreshold := durationEnvOrDefault("SOAK_SUCCESS_TEARDOWN_THRESHOLD", 24*time.Hour)
	successTeardownInterval := durationEnvOrDefault("SOAK_SUCCESS_TEARDOWN_CHECK_INTERVAL", 10*time.Minute)
	successTeardownHeartbeatStaleAfter := durationEnvOrDefault("SOAK_SUCCESS_TEARDOWN_HEARTBEAT_STALE_AFTER", 15*time.Minute)
	successTeardownSources := listEnvOrDefault("SOAK_SUCCESS_TEARDOWN_SOURCES", []string{"pr-*"})
	prMaxAgeEnabled := envOrDefault("SOAK_PR_MAX_AGE_ENABLED", "false") == "true"
	prMaxAgeThreshold := durationEnvOrDefault("SOAK_PR_MAX_AGE_THRESHOLD", 24*time.Hour)
	prMaxAgeInterval := durationEnvOrDefault("SOAK_PR_MAX_AGE_CHECK_INTERVAL", 10*time.Minute)
	prMaxAgeSources := listEnvOrDefault("SOAK_PR_MAX_AGE_SOURCES", []string{"pr-*"})
	prMaxAgeAction := orchestrator.PRMaxAgeAction(envOrDefault("SOAK_PR_MAX_AGE_ACTION", string(orchestrator.PRMaxAgeActionStop)))
	failedSourcePauseEnabled := envOrDefault("SOAK_FAILED_SOURCE_PAUSE_ENABLED", "false") == "true"
	failedSourcePauseInterval := durationEnvOrDefault("SOAK_FAILED_SOURCE_PAUSE_CHECK_INTERVAL", 10*time.Minute)
	failedSourcePauseSources := listEnvOrDefault("SOAK_FAILED_SOURCE_PAUSE_SOURCES", []string{"main"})
	platformLogMonitorEnabled := envOrDefault("SOAK_PLATFORM_LOG_MONITOR_ENABLED", "true") == "true"
	platformLogPollInterval := durationEnvOrDefault("SOAK_PLATFORM_LOG_POLL_INTERVAL", time.Minute)
	volumeInventoryPollInterval := durationEnvOrDefault("SOAK_VOLUME_INVENTORY_POLL_INTERVAL", 10*time.Minute)
	unattachedVolumeGCEnabled := envOrDefault("SOAK_UNATTACHED_VOLUME_GC_ENABLED", "true") == "true"
	unattachedVolumeTTL := durationEnvOrDefault("SOAK_UNATTACHED_VOLUME_TTL", 2*time.Hour)
	if !unattachedVolumeGCEnabled {
		unattachedVolumeTTL = 0
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	webhookSecret := os.Getenv("GITHUB_WEBHOOK_SECRET")
	webhookDeployEnabled := envOrDefault("GITHUB_WEBHOOK_DEPLOY_ENABLED", "false") == "true"
	prRepositoryAllowlist := listEnvOrDefault("SOAK_PR_REPO_ALLOWLIST", []string{"benbjohnson/litestream"})
	prKeepAliveLabel := envOrDefault("SOAK_PR_KEEP_ALIVE_LABEL", "soak:keep-alive")
	prStatePollEnabled := envOrDefault("SOAK_PR_STATE_POLL_ENABLED", "false") == "true"
	prStatePollInterval := durationEnvOrDefault("SOAK_PR_STATE_POLL_INTERVAL", 15*time.Minute)
	prStateRateLimitVisibilityThreshold := durationEnvOrDefault("SOAK_PR_STATE_RATE_LIMIT_VISIBILITY_THRESHOLD", time.Hour)
	if len(prRepositoryAllowlist) > 1 {
		slog.Warn("Multiple upstream PR repositories can collide on pr-N source names; keep SOAK_PR_REPO_ALLOWLIST single-repository until source names include the repository", "repositories", strings.Join(prRepositoryAllowlist, ","))
	}
	listenAddr := envOrDefault("LISTEN_ADDR", ":8080")

	db, err := model.Open(dbPath)
	if err != nil {
		slog.Error("Failed to open database", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := db.Close(); err != nil {
			slog.Error("Failed to close database", "error", err)
		}
	}()
	if err := orchestrator.SyncMeteringWindows(db, time.Now().UTC()); err != nil {
		slog.Error("Failed to sync metering windows", "error", err)
	}

	metrics := orchestrator.NewControlMetrics(db)
	alerts := orchestrator.NewAlertDispatcher(db, controlBaseURL, alertWebhookURL, alertWebhookToken)
	fly := flyapi.NewClient(workerAppName, flyToken)
	mgr := orchestrator.NewManager(fly, db, metrics, alerts, workerAppName, orchestrator.ReplicaConfig{
		Bucket:    s3Bucket,
		Endpoint:  s3Endpoint,
		AccessKey: s3AccessKey,
		SecretKey: s3SecretKey,
		Region:    s3Region,
	}, controlBaseURL, platformLogToken)
	deployer := orchestrator.NewDeployer(mgr, db, workerAppName, webhookDeployEnabled)
	go deployer.ResumePendingRollouts(ctx)
	webhookHandler := orchestrator.NewWebhookHandler(orchestrator.WebhookHandlerConfig{
		Context:               ctx,
		Secret:                webhookSecret,
		DeployEnabled:         webhookDeployEnabled,
		PRRepositoryAllowlist: prRepositoryAllowlist,
		PRKeepAliveLabel:      prKeepAliveLabel,
	}, deployer, mgr)
	prStatePoller := orchestrator.NewPRStatePoller(orchestrator.PRStatePollerConfig{
		GitHubToken:                  strings.TrimSpace(os.Getenv("GITHUB_TOKEN")),
		RepositoryAllowlist:          prRepositoryAllowlist,
		KeepAliveLabel:               prKeepAliveLabel,
		PollInterval:                 prStatePollInterval,
		RateLimitVisibilityThreshold: prStateRateLimitVisibilityThreshold,
	}, mgr)
	api := orchestrator.NewAPIWithContext(ctx, db, fly, metrics, alerts, mgr, deployer)
	go api.WarmDashboard()
	go db.WarmRecentPerfBuckets(12)
	go db.RefreshLitestreamReleaseTags(ctx)

	mux := http.NewServeMux()
	mux.Handle("POST /webhooks/github", webhookHandler)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		if err := db.HealthCheck(ctx); err != nil {
			slog.Warn("Health check failed: control db unhealthy", "error", err)
			http.Error(w, "control db unhealthy", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		if _, err := fmt.Fprintln(w, "ok"); err != nil {
			slog.Debug("Failed to write health response", "error", err)
		}
	})
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.Handle("GET /debug/pprof/", http.DefaultServeMux)
	api.RegisterRoutes(mux)

	handler := newControlAuthHandler(mux, basicAuthUsername, basicAuthPassword, adminBearerToken, adminBasicFallbackEnabled, workerToken)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		slog.Info("Shutting down")
		cancel()
	}()

	orchestrator.ConfigureEnvironmentalFailurePolicy(orchestrator.EnvironmentalFailurePolicy{
		Bucket:                   s3Bucket,
		EscalateAfterConsecutive: intEnvOrDefault("SOAK_ENV_ESCALATION_FAILURES", 2),
	})

	go mgr.RunExpiryLoop(ctx)
	go mgr.RunDBRetentionLoop(ctx, intEnvOrDefault("SOAK_DB_RETENTION_DAYS", 30))
	go mgr.RunHeartbeatMonitor(ctx, 5*time.Minute)
	go mgr.RunDormantFleetAlertLoop(ctx, dormantFleetAlertPolicy)
	go mgr.RunRCGateLoop(ctx, 5*time.Minute)
	if fleetEnabled {
		go mgr.RunFleetReconciler(ctx, orchestrator.DefaultMainFleet(), 10*time.Minute)
	}
	if dormancyEnabled {
		go mgr.RunDormancyLoop(ctx, orchestrator.DormancyPolicy{
			Threshold:     dormancyThreshold,
			CheckInterval: dormancyInterval,
			MinFailures:   dormancyMinFailures,
		})
	}
	if successTeardownEnabled {
		go mgr.RunSuccessTeardownLoop(ctx, orchestrator.SuccessTeardownPolicy{
			Threshold:           successTeardownThreshold,
			CheckInterval:       successTeardownInterval,
			HeartbeatStaleAfter: successTeardownHeartbeatStaleAfter,
			SourceAllowlist:     successTeardownSources,
		})
	}
	if prMaxAgeEnabled {
		go mgr.RunPRMaxAgeLoop(ctx, orchestrator.PRMaxAgePolicy{
			Threshold:       prMaxAgeThreshold,
			CheckInterval:   prMaxAgeInterval,
			SourceAllowlist: prMaxAgeSources,
			Action:          prMaxAgeAction,
		})
	}
	if failedSourcePauseEnabled {
		go mgr.RunFailedSourcePauseLoop(ctx, orchestrator.FailedSourcePausePolicy{
			CheckInterval:   failedSourcePauseInterval,
			SourceAllowlist: failedSourcePauseSources,
		})
	}
	if prStatePollEnabled {
		go prStatePoller.Run(ctx)
	}
	if platformLogMonitorEnabled {
		go mgr.RunPlatformLogMonitor(ctx, platformLogPollInterval)
	}
	go mgr.RunVolumeInventoryMonitor(ctx, volumeInventoryPollInterval, unattachedVolumeTTL)
	go mgr.RunPendingReplicaCleanupLoop(ctx, volumeInventoryPollInterval)
	go mgr.RunMissingFlyMachineMonitor(ctx, volumeInventoryPollInterval)

	slog.Info("soakctl starting",
		"listen", listenAddr,
		"worker_app", workerAppName,
		"s3_bucket", s3Bucket,
		"control_base_url", controlBaseURL,
		"alerts_enabled", alerts.Enabled(),
		"basic_auth_enabled", basicAuthUsername != "" && basicAuthPassword != "",
		"admin_bearer_enabled", adminBearerToken != "",
		"admin_basic_fallback_enabled", adminBasicFallbackEnabled,
		"fleet_enabled", fleetEnabled,
		"dormancy_enabled", dormancyEnabled,
		"dormancy_threshold", dormancyThreshold,
		"dormancy_check_interval", dormancyInterval,
		"dormancy_min_failures", dormancyMinFailures,
		"dormant_fleet_alert_threshold", dormantFleetAlertPolicy.Threshold,
		"dormant_fleet_alert_check_interval", dormantFleetAlertPolicy.CheckInterval,
		"success_teardown_enabled", successTeardownEnabled,
		"success_teardown_threshold", successTeardownThreshold,
		"success_teardown_check_interval", successTeardownInterval,
		"success_teardown_heartbeat_stale_after", successTeardownHeartbeatStaleAfter,
		"success_teardown_sources", strings.Join(successTeardownSources, ","),
		"pr_max_age_enabled", prMaxAgeEnabled,
		"pr_max_age_threshold", prMaxAgeThreshold,
		"pr_max_age_check_interval", prMaxAgeInterval,
		"pr_max_age_sources", strings.Join(prMaxAgeSources, ","),
		"pr_max_age_action", string(prMaxAgeAction),
		"failed_source_pause_enabled", failedSourcePauseEnabled,
		"failed_source_pause_check_interval", failedSourcePauseInterval,
		"failed_source_pause_sources", strings.Join(failedSourcePauseSources, ","),
		"platform_log_monitor_enabled", platformLogMonitorEnabled,
		"platform_log_poll_interval", platformLogPollInterval,
		"volume_inventory_poll_interval", volumeInventoryPollInterval,
		"unattached_volume_gc_enabled", unattachedVolumeGCEnabled,
		"unattached_volume_ttl", unattachedVolumeTTL,
		"platform_log_token_overridden", platformLogToken != flyToken,
		"webhook_deploy_enabled", webhookDeployEnabled,
		"pr_repository_allowlist", strings.Join(prRepositoryAllowlist, ","),
		"pr_keep_alive_label", prKeepAliveLabel,
		"pr_state_poll_enabled", prStatePollEnabled,
		"pr_state_poll_interval", prStatePollInterval,
		"pr_state_rate_limit_visibility_threshold", prStateRateLimitVisibilityThreshold,
	)

	server := &http.Server{
		Addr:              listenAddr,
		Handler:           newRequestTimeoutHandler(handler, defaultRequestTimeout, sourceTeardownTimeout, sourceTeardownResponseGrace),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      defaultRequestTimeout,
		IdleTimeout:       30 * time.Second,
	}
	shutdownErrCh := make(chan error, 1)
	go func() {
		shutdownErrCh <- shutdownOnCancel(ctx, server, shutdownTimeout, api.WaitForBackground)
	}()

	if err := server.ListenAndServe(); err != http.ErrServerClosed {
		slog.Error("Server failed", "error", err)
		os.Exit(1)
	}
	if ctx.Err() != nil {
		if err := <-shutdownErrCh; err != nil {
			slog.Error("Shutdown failed", "error", err)
			os.Exit(1)
		}
	}
	webhookHandler.WaitForRetirements()
}

func newRequestTimeoutHandler(next http.Handler, defaultTimeout, teardownTimeout, responseGrace time.Duration) http.Handler {
	defaultHandler := http.TimeoutHandler(next, defaultTimeout, requestTimeoutResponse)
	teardownHandler := http.TimeoutHandler(next, teardownTimeout, sourceTeardownTimeoutResponse)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != sourceTeardownRequestPath {
			defaultHandler.ServeHTTP(w, r)
			return
		}

		teardownCtx, cancel := context.WithTimeout(r.Context(), teardownTimeout)
		defer cancel()
		teardownDeadline, _ := teardownCtx.Deadline()
		if err := http.NewResponseController(w).SetWriteDeadline(teardownDeadline.Add(responseGrace)); err != nil {
			slog.Error("Failed to extend source teardown response deadline", "error", err)
			http.Error(w, "failed to extend response deadline", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		teardownHandler.ServeHTTP(w, r.WithContext(teardownCtx))
	})
}

func shutdownOnCancel(ctx context.Context, server shutdowner, timeout time.Duration, waitForBackground func(context.Context) error) error {
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	shutdownErr := server.Shutdown(shutdownCtx)
	if waitForBackground == nil {
		return shutdownErr
	}
	return errors.Join(shutdownErr, waitForBackground(shutdownCtx))
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func durationEnvOrDefault(key string, def time.Duration) time.Duration {
	raw := os.Getenv(key)
	if raw == "" {
		return def
	}
	value, err := time.ParseDuration(raw)
	if err != nil {
		return def
	}
	return value
}

func dormantFleetAlertPolicyFromEnv() orchestrator.DormantFleetAlertPolicy {
	return orchestrator.DormantFleetAlertPolicy{
		Threshold:     durationEnvOrDefault("SOAK_DORMANT_FLEET_ALERT_THRESHOLD", 2*time.Hour),
		CheckInterval: durationEnvOrDefault("SOAK_DORMANT_FLEET_ALERT_CHECK_INTERVAL", 10*time.Minute),
	}
}

func intEnvOrDefault(key string, def int) int {
	raw := os.Getenv(key)
	if raw == "" {
		return def
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		return def
	}
	return value
}

func listEnvOrDefault(key string, def []string) []string {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}

	values := make([]string, 0)
	for _, part := range strings.Split(raw, ",") {
		value := strings.TrimSpace(part)
		if value == "" {
			continue
		}
		values = append(values, value)
	}
	if len(values) == 0 {
		return def
	}
	return values
}

func newAuthMiddleware(username, password, adminBearerToken string, adminBasicFallbackEnabled bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if skipBasicAuth(r) {
				next.ServeHTTP(w, r)
				return
			}

			if strings.HasPrefix(r.URL.Path, "/api/admin/") {
				if isAdminBearerAuthorized(r, adminBearerToken) {
					next.ServeHTTP(w, r)
					return
				}
				if adminBasicFallbackEnabled && isBasicAuthorized(r, username, password) {
					next.ServeHTTP(w, r)
					return
				}
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}

			if isAdminBearerAuthorized(r, adminBearerToken) {
				next.ServeHTTP(w, r)
				return
			}

			if username == "" || password == "" {
				next.ServeHTTP(w, r)
				return
			}

			if isBasicAuthorized(r, username, password) {
				next.ServeHTTP(w, r)
				return
			}

			w.Header().Set("WWW-Authenticate", `Basic realm="litestream-soak-ctl"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
		})
	}
}

func isBasicAuthorized(r *http.Request, username, password string) bool {
	if username == "" || password == "" {
		return false
	}
	providedUser, providedPassword, ok := r.BasicAuth()
	return ok &&
		subtle.ConstantTimeCompare([]byte(providedUser), []byte(username)) == 1 &&
		subtle.ConstantTimeCompare([]byte(providedPassword), []byte(password)) == 1
}

func isAdminBearerAuthorized(r *http.Request, adminBearerToken string) bool {
	if adminBearerToken == "" || !strings.HasPrefix(r.URL.Path, "/api/admin/") {
		return false
	}
	authHeader := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(authHeader, "Bearer ") {
		return false
	}
	providedToken := strings.TrimSpace(strings.TrimPrefix(authHeader, "Bearer "))
	return subtle.ConstantTimeCompare([]byte(providedToken), []byte(adminBearerToken)) == 1
}

func skipBasicAuth(r *http.Request) bool {
	if (r.Method == http.MethodGet || r.Method == http.MethodHead) &&
		(r.URL.Path == "/healthz" || r.URL.Path == "/metrics") {
		return true
	}
	if r.Method == http.MethodPost && r.URL.Path == "/webhooks/github" {
		return true
	}
	return isWorkerReportPath(r)
}

func isWorkerReportPath(r *http.Request) bool {
	if r.Method != http.MethodPost {
		return false
	}
	return strings.HasPrefix(r.URL.Path, "/api/workers/") &&
		(strings.HasSuffix(r.URL.Path, "/heartbeat") || strings.HasSuffix(r.URL.Path, "/verifications") || strings.HasSuffix(r.URL.Path, "/events"))
}

func isWorkerBearerAuthorized(r *http.Request, workerToken string) bool {
	if workerToken == "" {
		return false
	}
	authHeader := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(authHeader, "Bearer ") {
		return false
	}
	providedToken := strings.TrimSpace(strings.TrimPrefix(authHeader, "Bearer "))
	return subtle.ConstantTimeCompare([]byte(providedToken), []byte(workerToken)) == 1
}

func newWorkerAuthMiddleware(workerToken string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !isWorkerReportPath(r) {
				next.ServeHTTP(w, r)
				return
			}
			if !isWorkerBearerAuthorized(r, workerToken) {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func newControlAuthHandler(handler http.Handler, username, password, adminBearerToken string, adminBasicFallbackEnabled bool, workerToken string) http.Handler {
	handler = newAuthMiddleware(username, password, adminBearerToken, adminBasicFallbackEnabled)(handler)
	return newWorkerAuthMiddleware(workerToken)(handler)
}
