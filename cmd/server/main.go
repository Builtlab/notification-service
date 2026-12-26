package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/redis/go-redis/v9"

	"github.com/QuDaMyker/notification-service/internal/apikey"
	"github.com/QuDaMyker/notification-service/internal/audit"
	"github.com/QuDaMyker/notification-service/internal/channel"
	"github.com/QuDaMyker/notification-service/internal/config"
	"github.com/QuDaMyker/notification-service/internal/logger"
	emailprovider "github.com/QuDaMyker/notification-service/internal/provider/email"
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

	emailSender, err := buildEmailSenderChain(cfg, providerLimiter, log)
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
	} else {
		store = service.NewMemoryStore(cfg.Broker.IdempotencyTTL)
		tmplEngine.SetStore(template.NewMemoryStore())
		auditStore = audit.NewMemoryStore()
		apiKeyStore = apikey.NewMemoryStore()
	}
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
	switch cfg.Broker.Driver {
	case "river":
		var err error
		riverBroker, err = broker.NewRiverBroker(ctx, broker.RiverConfig{
			Pool:        pgStore.Pool(),
			Concurrency: cfg.Broker.Concurrency,
			MaxAttempts: cfg.Broker.MaxRetries,
			AutoMigrate: cfg.Database.AutoMigrate,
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

	serverOpts := []httpapi.ServerOption{
		httpapi.WithAPIKeyManager(keyManager, cfg.Auth.AdminAPIKeys),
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

func buildEmailSenderChain(cfg config.Config, limiter ratelimit.QuotaLimiter, log *slog.Logger) (channel.Sender, error) {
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
	return channel.NewFallbackSender(senders, log), nil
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
