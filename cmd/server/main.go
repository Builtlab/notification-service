package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/redis/go-redis/v9"

	"github.com/QuDaMyker/notification-service/internal/apikey"
	"github.com/QuDaMyker/notification-service/internal/audit"
	"github.com/QuDaMyker/notification-service/internal/channel"
	"github.com/QuDaMyker/notification-service/internal/config"
	"github.com/QuDaMyker/notification-service/internal/configstore"
	"github.com/QuDaMyker/notification-service/internal/domain"
	"github.com/QuDaMyker/notification-service/internal/logger"
	emailprovider "github.com/QuDaMyker/notification-service/internal/provider/email"
	fcmprovider "github.com/QuDaMyker/notification-service/internal/provider/fcm"
	"github.com/QuDaMyker/notification-service/internal/ratelimit"
	"github.com/QuDaMyker/notification-service/internal/service"
	"github.com/QuDaMyker/notification-service/internal/storage/postgres"
	"github.com/QuDaMyker/notification-service/internal/template"
	"github.com/QuDaMyker/notification-service/internal/transport/broker"
	"github.com/QuDaMyker/notification-service/internal/transport/httpapi"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "fatal: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	log := logger.New(cfg.App.LogLevel, cfg.App.LogFormat)

	tmplEngine, err := template.NewEngine(cfg.Templates.Dir)
	if err != nil {
		return fmt.Errorf("init template engine: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var redisClient *redis.Client
	cacheDriver := "memory"
	if cfg.Redis.Addr != "" {
		rc := redis.NewClient(&redis.Options{
			Addr:     cfg.Redis.Addr,
			Password: cfg.Redis.Password,
			DB:       cfg.Redis.DB,
		})
		if err := rc.Ping(ctx).Err(); err != nil {
			_ = rc.Close()
			return fmt.Errorf("ping redis %s: %w", cfg.Redis.Addr, err)
		}
		defer func() { _ = rc.Close() }()
		redisClient = rc
		cacheDriver = "redis"
	}

	registry := channel.NewRegistry()
	var providerLimiter ratelimit.QuotaLimiter
	if cfg.RateLimit.ProviderRPS > 0 {
		if redisClient != nil {
			providerLimiter = ratelimit.NewRedisLimiter(redisClient, "ntf:rl:provider:", cfg.RateLimit.ProviderRPS, cfg.RateLimit.ProviderBurst, log)
		} else {
			providerLimiter = ratelimit.New(cfg.RateLimit.ProviderRPS, cfg.RateLimit.ProviderBurst)
		}
	}

	var cooldownStore channel.CooldownStore
	if redisClient != nil {
		cooldownStore = channel.NewRedisCooldownStore(redisClient, "ntf:cb:provider:", log)
	} else {
		cooldownStore = channel.NewMemoryCooldownStore()
	}

	emailSender, err := buildEmailSenderChain(cfg, providerLimiter, cooldownStore, log)
	if err != nil {
		return err
	}
	registry.Register(emailSender)

	// Future channels can be wired here once credentials are configured:
	// registry.Register(fcm.NewSender(...))
	// registry.Register(sms.NewSender(...))

	var (
		store       service.Store
		pgStore     *postgres.Store
		auditStore  audit.Store
		apiKeyStore apikey.Store
		cfgStore    configstore.Store
		storeDriver = "memory"
	)
	if cfg.Database.URL != "" {
		var err error
		pgStore, err = postgres.NewStore(ctx, cfg.Database.URL, cfg.Database.MaxConns, cfg.Database.AutoMigrate)
		if err != nil {
			return fmt.Errorf("init postgres store: %w", err)
		}
		defer pgStore.Close()
		store = pgStore
		storeDriver = "postgres"
		tmplEngine.SetStore(postgres.NewTemplateStore(pgStore.Pool()))
		auditStore = postgres.NewAuditStore(pgStore.Pool())
		apiKeyStore = postgres.NewAPIKeyStore(pgStore.Pool())
		cfgStore = postgres.NewConfigStore(pgStore.Pool())
	} else {
		store = service.NewMemoryStore(cfg.Broker.IdempotencyTTL)
		tmplEngine.SetStore(template.NewMemoryStore())
		auditStore = audit.NewMemoryStore()
		apiKeyStore = apikey.NewMemoryStore()
		cfgStore = configstore.NewMemoryStore()
	}

	dynamicEmail := channel.NewDynamicSender(domain.ChannelEmail, emailSender, cfg.Email.EffectiveProviders())
	reloadEmailProviders := func(rctx context.Context) ([]string, error) {
		next, names, err := buildEmailSenderFromStore(rctx, cfgStore, cfg, providerLimiter, cooldownStore, log)
		if err != nil {
			return dynamicEmail.ActiveProviders(), err
		}
		if next != nil && len(names) > 0 {
			dynamicEmail.Swap(next, names)
			log.Info("reloaded email provider fallback chain from configuration_data", "providers", names)
			return names, nil
		}
		// Fallback to env-configured chain when no enabled DB providers exist
		envSender, envErr := buildEmailSenderChain(cfg, providerLimiter, cooldownStore, log)
		if envErr == nil && envSender != nil {
			envNames := cfg.Email.EffectiveProviders()
			dynamicEmail.Swap(envSender, envNames)
			return envNames, nil
		}
		return dynamicEmail.ActiveProviders(), nil
	}
	if _, err := reloadEmailProviders(ctx); err != nil {
		log.Warn("initial dynamic email provider load failed, using env fallback", "error", err)
	}
	registry.Register(dynamicEmail)

	var initialFCMSender channel.Sender = fcmprovider.NewStubSender()
	var initialFCMNames []string
	if envFCM, fcmErr := buildFCMSenderFromEnv(cfg); fcmErr == nil && envFCM != nil {
		initialFCMSender = envFCM
		initialFCMNames = []string{fmt.Sprintf("fcm_v1(env:%s)", envFCM.ProjectID())}
	}
	dynamicFCM := channel.NewDynamicSender(domain.ChannelFCM, initialFCMSender, initialFCMNames)
	reloadFCMProviders := func(rctx context.Context) ([]string, error) {
		next, names, err := buildFCMSenderFromStore(rctx, cfgStore, cfg, log)
		if err != nil {
			return dynamicFCM.ActiveProviders(), err
		}
		if next != nil && next.HasAnySender() {
			dynamicFCM.Swap(next, names)
			log.Info("reloaded fcm providers from configuration_data", "providers", names)
			return names, nil
		}
		if envFCM, envErr := buildFCMSenderFromEnv(cfg); envErr == nil && envFCM != nil {
			envNames := []string{fmt.Sprintf("fcm_v1(env:%s)", envFCM.ProjectID())}
			dynamicFCM.Swap(envFCM, envNames)
			return envNames, nil
		}
		dynamicFCM.Swap(fcmprovider.NewStubSender(), nil)
		return nil, nil
	}
	if _, err := reloadFCMProviders(ctx); err != nil {
		log.Warn("initial dynamic fcm provider load failed, using env fallback", "error", err)
	}
	registry.Register(dynamicFCM)
	auditLog := audit.NewLogger(auditStore, log)
	keyManager := apikey.NewManager(apiKeyStore)
	if redisClient != nil {
		keyManager.SetCache(apikey.NewRedisCache(redisClient, "ntf:apikey:"))
	}

	var (
		pub         broker.Publisher
		consumer    broker.Consumer
		riverBroker *broker.RiverBroker
	)
	defaultDeferPolicy := broker.RateLimitDeferPolicy{
		MaxConsecutive429: cfg.Broker.RateLimitDeferThreshold,
		Templates:         cfg.Broker.RateLimitDeferTemplates,
		NextDayHourUTC:    cfg.Broker.RateLimitDeferNextDayHourUT,
	}
	switch cfg.Broker.Driver {
	case "river":
		var err error
		riverBroker, err = broker.NewRiverBroker(ctx, broker.RiverConfig{
			Pool:                 pgStore.Pool(),
			Concurrency:          cfg.Broker.Concurrency,
			BulkConcurrency:      cfg.Broker.BulkConcurrency,
			MaxAttempts:          cfg.Broker.MaxRetries,
			AutoMigrate:          cfg.Database.AutoMigrate,
			RateLimitDeferPolicy: defaultDeferPolicy,
		}, log)
		if err != nil {
			return fmt.Errorf("init river broker: %w", err)
		}
		pub = riverBroker
		consumer = riverBroker
	default:
		mb := broker.NewMemoryBroker(cfg.Broker.Concurrency, cfg.Broker.BufferSize, log)
		pub = mb
		consumer = mb
	}

	dispatcher := service.NewDispatcher(
		registry,
		tmplEngine,
		pub,
		store,
		service.RetryPolicy{
			MaxAttempts:    cfg.Broker.MaxRetries,
			InitialBackoff: cfg.Broker.InitialBackoff,
			MaxBackoff:     cfg.Broker.MaxBackoff,
		},
		log,
	)

	if riverBroker != nil {
		riverBroker.SetAttemptHandler(dispatcher.ProcessOnce)
	}

	if err := consumer.Start(ctx, dispatcher.Process); err != nil {
		return fmt.Errorf("start broker: %w", err)
	}

	reloadRuntimeConfigs := func(rctx context.Context) ([]string, error) {
		if riverBroker != nil {
			policy := loadRateLimitDeferPolicyFromStore(rctx, cfgStore, defaultDeferPolicy)
			riverBroker.SetRateLimitDeferPolicy(policy)
		}
		emailProviders, emailErr := reloadEmailProviders(rctx)
		fcmProviders, fcmErr := reloadFCMProviders(rctx)
		combined := append(append([]string(nil), emailProviders...), fcmProviders...)
		if emailErr != nil {
			return combined, emailErr
		}
		return combined, fcmErr
	}
	_, _ = reloadRuntimeConfigs(ctx)

	serverOpts := []httpapi.ServerOption{
		httpapi.WithAPIKeyManager(keyManager, cfg.Auth.AdminAPIKeys),
		httpapi.WithConfigStore(cfgStore, reloadRuntimeConfigs),
		httpapi.WithResendWebhookSecret(cfg.Resend.WebhookSecret),
		httpapi.WithCooldownStore(cooldownStore),
	}
	if cfg.RateLimit.Enabled && cfg.RateLimit.RPS > 0 {
		var lim ratelimit.QuotaLimiter
		if redisClient != nil {
			lim = ratelimit.NewRedisLimiter(redisClient, "ntf:rl:http:", cfg.RateLimit.RPS, cfg.RateLimit.Burst, log)
		} else {
			lim = ratelimit.New(cfg.RateLimit.RPS, cfg.RateLimit.Burst)
		}
		serverOpts = append(serverOpts, httpapi.WithRateLimiter(lim))
	}
	httpHandler := httpapi.NewServer(
		dispatcher,
		auditLog,
		cfg.Auth.APIKeys,
		log,
		serverOpts...,
	)
	httpServer := &http.Server{
		Addr:         cfg.HTTP.Addr,
		Handler:      httpHandler,
		ReadTimeout:  cfg.HTTP.ReadTimeout,
		WriteTimeout: cfg.HTTP.WriteTimeout,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Info("notification-service started",
			"addr", cfg.HTTP.Addr,
			"env", cfg.App.Env,
			"email_provider", emailSender.Name(),
			"store_driver", storeDriver,
			"broker_driver", cfg.Broker.Driver,
			"cache_driver", cacheDriver,
			"templates_loaded", len(tmplEngine.List()),
		)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("http server error: %w", err)
		}
	case <-ctx.Done():
		log.Info("shutdown signal received, draining connections and queue")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.HTTP.ShutdownTimeout)
	defer cancel()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Error("http server shutdown error", "error", err)
	}
	if err := consumer.Close(); err != nil {
		log.Error("broker close error", "error", err)
	}

	log.Info("notification-service stopped cleanly")
	return nil
}

func buildEmailSenderChain(cfg config.Config, limiter ratelimit.QuotaLimiter, cooldownStore channel.CooldownStore, log *slog.Logger) (channel.Sender, error) {
	providers := cfg.Email.EffectiveProviders()
	senders := make([]channel.Sender, 0, len(providers))
	for _, name := range providers {
		s, err := buildSingleEmailSender(name, cfg, log)
		if err != nil {
			return nil, err
		}
		if limiter != nil {
			s = channel.WrapWithLimiter(s, limiter)
		}
		senders = append(senders, s)
	}
	return channel.NewFallbackSenderWithOptions(senders, channel.FallbackOptions{
		QuotaCooldown:               cfg.RateLimit.ProviderQuotaCooldown,
		LockDailyQuotaUntilMidnight: cfg.RateLimit.ProviderDailyQuotaLockMidnight,
		CooldownStore:               cooldownStore,
		Logger:                      log,
	}), nil
}

func buildSingleEmailSender(name string, cfg config.Config, log *slog.Logger) (channel.Sender, error) {
	switch name {
	case "cloudflare":
		return emailprovider.NewCloudflareSender(emailprovider.CloudflareConfig{
			AccountID:   cfg.Cloudflare.AccountID,
			APIToken:    cfg.Cloudflare.APIToken,
			BaseURL:     cfg.Cloudflare.BaseURL,
			HTTPTimeout: cfg.Cloudflare.HTTPTimeout,
			DefaultFrom: cfg.Email.DefaultFrom,
			DefaultName: cfg.Email.DefaultFromName,
		}), nil
	case "resend":
		return emailprovider.NewResendSender(emailprovider.ResendConfig{
			APIKey:      cfg.Resend.APIKey,
			BaseURL:     cfg.Resend.BaseURL,
			HTTPTimeout: cfg.Resend.HTTPTimeout,
			DefaultFrom: cfg.Email.DefaultFrom,
			DefaultName: cfg.Email.DefaultFromName,
		}), nil
	case "mailjet":
		return emailprovider.NewMailjetSender(emailprovider.MailjetConfig{
			APIKey:      cfg.Mailjet.APIKey,
			SecretKey:   cfg.Mailjet.SecretKey,
			BaseURL:     cfg.Mailjet.BaseURL,
			HTTPTimeout: cfg.Mailjet.HTTPTimeout,
			DefaultFrom: cfg.Email.DefaultFrom,
			DefaultName: cfg.Email.DefaultFromName,
		}), nil
	case "mailrelay":
		return emailprovider.NewMailrelaySender(emailprovider.MailrelayConfig{
			APIKey:      cfg.Mailrelay.APIKey,
			BaseURL:     cfg.Mailrelay.BaseURL,
			HTTPTimeout: cfg.Mailrelay.HTTPTimeout,
			DefaultFrom: cfg.Email.DefaultFrom,
			DefaultName: cfg.Email.DefaultFromName,
		}), nil
	case "smtp":
		return emailprovider.NewSMTPSender(emailprovider.SMTPConfig{
			Host:        cfg.SMTP.Host,
			Port:        cfg.SMTP.Port,
			Username:    cfg.SMTP.Username,
			Password:    cfg.SMTP.Password,
			TLSMode:     cfg.SMTP.TLSMode,
			Timeout:     cfg.SMTP.Timeout,
			DefaultFrom: cfg.Email.DefaultFrom,
			DefaultName: cfg.Email.DefaultFromName,
		}), nil
	case "log":
		return emailprovider.NewLogSender(log, cfg.Email.DefaultFrom), nil
	default:
		return nil, fmt.Errorf("unsupported email provider: %s", name)
	}
}

func buildEmailSenderFromStore(
	ctx context.Context,
	store configstore.Store,
	baseCfg config.Config,
	limiter ratelimit.QuotaLimiter,
	cooldownStore channel.CooldownStore,
	log *slog.Logger,
) (channel.Sender, []string, error) {
	items, err := store.ListItems(ctx, configstore.CategoryEmailProviders)
	if err != nil {
		return nil, nil, err
	}
	senders := make([]channel.Sender, 0, len(items))
	names := make([]string, 0, len(items))

	for _, it := range items {
		if !it.IsEnabled {
			continue
		}
		providerType := strings.ToLower(strings.TrimSpace(mapString(it.Value, "provider")))
		if providerType == "" {
			providerType = strings.ToLower(strings.TrimSpace(it.Key))
		}
		mergedCfg := applyProviderOverrides(baseCfg, providerType, it.Value)
		s, err := buildSingleEmailSender(providerType, mergedCfg, log)
		if err != nil {
			log.Warn("skipping invalid email provider config in configuration_data", "key", it.Key, "error", err)
			continue
		}
		if limiter != nil {
			s = channel.WrapWithLimiter(s, limiter)
		}
		senders = append(senders, s)
		names = append(names, fmt.Sprintf("%s(p%d)", s.Name(), it.Priority))
	}
	if len(senders) == 0 {
		return nil, nil, nil
	}
	return channel.NewFallbackSenderWithOptions(senders, channel.FallbackOptions{
		QuotaCooldown:               baseCfg.RateLimit.ProviderQuotaCooldown,
		LockDailyQuotaUntilMidnight: baseCfg.RateLimit.ProviderDailyQuotaLockMidnight,
		CooldownStore:               cooldownStore,
		Logger:                      log,
	}), names, nil
}

func applyProviderOverrides(cfg config.Config, provider string, v map[string]any) config.Config {
	if df := mapString(v, "default_from"); df != "" {
		cfg.Email.DefaultFrom = df
	}
	if dn := mapString(v, "default_from_name"); dn != "" {
		cfg.Email.DefaultFromName = dn
	}
	switch provider {
	case "resend":
		if s := mapString(v, "api_key"); s != "" {
			cfg.Resend.APIKey = s
		}
		if s := mapString(v, "base_url"); s != "" {
			cfg.Resend.BaseURL = s
		}
	case "mailjet":
		if s := mapString(v, "api_key"); s != "" {
			cfg.Mailjet.APIKey = s
		}
		if s := mapString(v, "secret_key"); s != "" {
			cfg.Mailjet.SecretKey = s
		}
		if s := mapString(v, "base_url"); s != "" {
			cfg.Mailjet.BaseURL = s
		}
	case "mailrelay":
		if s := mapString(v, "api_key"); s != "" {
			cfg.Mailrelay.APIKey = s
		}
		if s := mapString(v, "base_url"); s != "" {
			cfg.Mailrelay.BaseURL = s
		}
	case "cloudflare":
		if s := mapString(v, "account_id"); s != "" {
			cfg.Cloudflare.AccountID = s
		}
		if s := mapString(v, "api_token"); s != "" {
			cfg.Cloudflare.APIToken = s
		}
		if s := mapString(v, "base_url"); s != "" {
			cfg.Cloudflare.BaseURL = s
		}
	case "smtp":
		if s := mapString(v, "host"); s != "" {
			cfg.SMTP.Host = s
		}
		if p := mapInt(v, "port"); p > 0 {
			cfg.SMTP.Port = p
		}
		if s := mapString(v, "username"); s != "" {
			cfg.SMTP.Username = s
		}
		if s := mapString(v, "password"); s != "" {
			cfg.SMTP.Password = s
		}
		if s := mapString(v, "tls_mode"); s != "" {
			cfg.SMTP.TLSMode = s
		}
	}
	return cfg
}

func mapString(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	if v, ok := m[key].(string); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

func mapInt(m map[string]any, key string) int {
	if m == nil {
		return 0
	}
	switch v := m[key].(type) {
	case float64:
		return int(v)
	case int:
		return v
	default:
		return 0
	}
}

func loadRateLimitDeferPolicyFromStore(
	ctx context.Context,
	store configstore.Store,
	fallback broker.RateLimitDeferPolicy,
) broker.RateLimitDeferPolicy {
	items, err := store.ListItems(ctx, configstore.CategoryDelivery)
	if err != nil {
		return fallback
	}
	for _, it := range items {
		if it.Key != "rate_limit_defer" {
			continue
		}
		if !it.IsEnabled {
			return broker.RateLimitDeferPolicy{MaxConsecutive429: 0}
		}
		out := fallback
		if n := mapInt(it.Value, "max_consecutive_429"); n > 0 {
			out.MaxConsecutive429 = n
		}
		if h, ok := it.Value["next_day_hour_utc"]; ok {
			switch hv := h.(type) {
			case float64:
				out.NextDayHourUTC = int(hv)
			case int:
				out.NextDayHourUTC = hv
			}
		}
		if rawTemplates, ok := it.Value["templates"].([]any); ok {
			var tmpls []string
			for _, elem := range rawTemplates {
				if s, ok := elem.(string); ok && strings.TrimSpace(s) != "" {
					tmpls = append(tmpls, strings.ToLower(strings.TrimSpace(s)))
				}
			}
			if len(tmpls) > 0 {
				out.Templates = tmpls
			}
		}
		return out
	}
	return fallback
}

func buildFCMSenderFromEnv(cfg config.Config) (*fcmprovider.Sender, error) {
	if cfg.FCM.ServiceAccountJSON == "" &&
		cfg.FCM.ServiceAccountBase64 == "" &&
		cfg.FCM.ServiceAccountPath == "" &&
		cfg.FCM.PrivateKey == "" {
		return nil, nil
	}
	return fcmprovider.NewSender(fcmprovider.Config{
		ProjectID:            cfg.FCM.ProjectID,
		ClientEmail:          cfg.FCM.ClientEmail,
		PrivateKey:           cfg.FCM.PrivateKey,
		ServiceAccountPath:   cfg.FCM.ServiceAccountPath,
		ServiceAccountJSON:   cfg.FCM.ServiceAccountJSON,
		ServiceAccountBase64: cfg.FCM.ServiceAccountBase64,
		BaseURL:              cfg.FCM.BaseURL,
		TokenURL:             cfg.FCM.TokenURL,
		HTTPTimeout:          cfg.FCM.HTTPTimeout,
	})
}

func buildFCMSenderFromStore(
	ctx context.Context,
	store configstore.Store,
	baseCfg config.Config,
	log *slog.Logger,
) (*fcmprovider.RouterSender, []string, error) {
	items, err := store.ListItems(ctx, configstore.CategoryFCMProviders)
	if err != nil {
		return nil, nil, err
	}
	byApp := make(map[string]*fcmprovider.Sender)
	var defaultSender *fcmprovider.Sender
	var names []string

	for _, it := range items {
		if !it.IsEnabled {
			continue
		}
		saJSON := mapString(it.Value, "service_account_json")
		if saJSON == "" {
			if saObj, ok := it.Value["service_account"].(map[string]any); ok {
				if raw, mErr := json.Marshal(saObj); mErr == nil {
					saJSON = string(raw)
				}
			}
		}
		s, err := fcmprovider.NewSender(fcmprovider.Config{
			ProjectID:            mapString(it.Value, "project_id"),
			ClientEmail:          mapString(it.Value, "client_email"),
			PrivateKey:           mapString(it.Value, "private_key"),
			ServiceAccountPath:   mapString(it.Value, "service_account_path"),
			ServiceAccountJSON:   saJSON,
			ServiceAccountBase64: mapString(it.Value, "service_account_base64"),
			BaseURL:              firstNonEmpty(mapString(it.Value, "base_url"), baseCfg.FCM.BaseURL),
			TokenURL:             firstNonEmpty(mapString(it.Value, "token_url"), baseCfg.FCM.TokenURL),
			HTTPTimeout:          baseCfg.FCM.HTTPTimeout,
		})
		if err != nil {
			log.Warn("skipping invalid fcm provider config in configuration_data", "key", it.Key, "error", err)
			continue
		}
		appID := strings.ToLower(mapString(it.Value, "app_id"))
		if appID != "" {
			byApp[appID] = s
			names = append(names, fmt.Sprintf("fcm_v1(%s:%s)", appID, s.ProjectID()))
		} else if defaultSender == nil {
			defaultSender = s
			names = append(names, fmt.Sprintf("fcm_v1(default:%s)", s.ProjectID()))
		}
	}
	if defaultSender == nil && len(byApp) == 0 {
		return nil, nil, nil
	}
	return fcmprovider.NewRouterSender(byApp, defaultSender), names, nil
}

func firstNonEmpty(a, b string) string {
	if strings.TrimSpace(a) != "" {
		return strings.TrimSpace(a)
	}
	return strings.TrimSpace(b)
}
