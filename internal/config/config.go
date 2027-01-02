package config

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all runtime configuration for notification-service.
type Config struct {
	App        AppConfig
	HTTP       HTTPConfig
	Auth       AuthConfig
	Database   DatabaseConfig
	Redis      RedisConfig
	Email      EmailConfig
	Cloudflare CloudflareConfig
	Resend     ResendConfig
	Mailjet    MailjetConfig
	Mailrelay  MailrelayConfig
	SMTP       SMTPConfig
	FCM        FCMConfig
	Templates  TemplatesConfig
	Broker     BrokerConfig
	RateLimit  RateLimitConfig
}

type DatabaseConfig struct {
	URL         string
	MaxConns    int32
	AutoMigrate bool
}

type RedisConfig struct {
	Addr     string
	Password string
	DB       int
}

type AppConfig struct {
	Env       string
	LogLevel  string
	LogFormat string
}

type HTTPConfig struct {
	Addr            string
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	ShutdownTimeout time.Duration
}

type AuthConfig struct {
	APIKeys      []string
	AdminAPIKeys []string
}

type EmailConfig struct {
	Provider        string   // single provider fallback when EMAIL_PROVIDERS is unset
	Providers       []string // ordered failover chain, e.g. ["resend", "mailjet", "smtp"]
	DefaultFrom     string
	DefaultFromName string
}

// EffectiveProviders returns the ordered list of email providers to try.
func (e EmailConfig) EffectiveProviders() []string {
	if len(e.Providers) > 0 {
		return e.Providers
	}
	if e.Provider != "" {
		return []string{e.Provider}
	}
	return []string{"log"}
}

type CloudflareConfig struct {
	AccountID   string
	APIToken    string
	BaseURL     string
	HTTPTimeout time.Duration
}

type ResendConfig struct {
	APIKey        string
	WebhookSecret string
	BaseURL       string
	HTTPTimeout   time.Duration
}

type MailjetConfig struct {
	APIKey      string
	SecretKey   string
	BaseURL     string
	HTTPTimeout time.Duration
}

type MailrelayConfig struct {
	APIKey      string
	BaseURL     string
	HTTPTimeout time.Duration
}

type SMTPConfig struct {
	Host     string
	Port     int
	Username string
	Password string
	TLSMode  string // implicit | starttls | none
	Timeout  time.Duration
}

type FCMConfig struct {
	ProjectID            string
	ClientEmail          string
	PrivateKey           string
	ServiceAccountPath   string
	ServiceAccountJSON   string
	ServiceAccountBase64 string
	BaseURL              string
	TokenURL             string
	HTTPTimeout          time.Duration
}

type TemplatesConfig struct {
	Dir string
}

type BrokerConfig struct {
	Driver                      string // memory | river (future: kafka | rabbitmq)
	Concurrency                 int
	BulkConcurrency             int
	BufferSize                  int
	MaxRetries                  int
	InitialBackoff              time.Duration
	MaxBackoff                  time.Duration
	IdempotencyTTL              time.Duration
	RateLimitDeferThreshold     int
	RateLimitDeferTemplates     []string
	RateLimitDeferNextDayHourUT int
}

type RateLimitConfig struct {
	Enabled                        bool
	RPS                            float64
	Burst                          int
	ProviderRPS                    float64
	ProviderBurst                  int
	ProviderQuotaCooldown          time.Duration
	ProviderDailyQuotaLockMidnight bool
}

// Load loads configuration from environment variables (optionally reading .env first if present).
func Load() (Config, error) {
	_ = loadDotEnv(".env")

	cfg := Config{
		App: AppConfig{
			Env:       getEnv("APP_ENV", "development"),
			LogLevel:  getEnv("LOG_LEVEL", "info"),
			LogFormat: getEnv("LOG_FORMAT", "json"),
		},
		HTTP: HTTPConfig{
			Addr:            getEnv("HTTP_ADDR", ":8080"),
			ReadTimeout:     getDuration("HTTP_READ_TIMEOUT", 10*time.Second),
			WriteTimeout:    getDuration("HTTP_WRITE_TIMEOUT", 15*time.Second),
			ShutdownTimeout: getDuration("HTTP_SHUTDOWN_TIMEOUT", 10*time.Second),
		},
		Auth: AuthConfig{
			APIKeys:      getCSV("API_KEYS"),
			AdminAPIKeys: getCSV("ADMIN_API_KEYS"),
		},
		Database: DatabaseConfig{
			URL:         getEnv("DATABASE_URL", ""),
			MaxConns:    int32(getInt("DATABASE_MAX_CONNS", 10)),
			AutoMigrate: getBool("DATABASE_AUTO_MIGRATE", true),
		},
		Redis: RedisConfig{
			Addr:     getEnv("REDIS_ADDR", ""),
			Password: getEnv("REDIS_PASSWORD", ""),
			DB:       getInt("REDIS_DB", 0),
		},
		Email: EmailConfig{
			Provider:        strings.ToLower(getEnv("EMAIL_PROVIDER", "log")),
			Providers:       getLowerCSV("EMAIL_PROVIDERS"),
			DefaultFrom:     getEnv("EMAIL_DEFAULT_FROM", "no-reply@example.com"),
			DefaultFromName: getEnv("EMAIL_DEFAULT_FROM_NAME", "Notification Service"),
		},
		Cloudflare: CloudflareConfig{
			AccountID:   getEnv("CLOUDFLARE_ACCOUNT_ID", ""),
			APIToken:    getEnv("CLOUDFLARE_API_TOKEN", ""),
			BaseURL:     strings.TrimRight(getEnv("CLOUDFLARE_API_BASE_URL", "https://api.cloudflare.com/client/v4"), "/"),
			HTTPTimeout: getDuration("CLOUDFLARE_HTTP_TIMEOUT", 10*time.Second),
		},
		Resend: ResendConfig{
			APIKey:        getEnv("RESEND_API_KEY", ""),
			WebhookSecret: getEnv("RESEND_WEBHOOK_SECRET", ""),
			BaseURL:       strings.TrimRight(getEnv("RESEND_API_BASE_URL", "https://api.resend.com"), "/"),
			HTTPTimeout:   getDuration("RESEND_HTTP_TIMEOUT", 10*time.Second),
		},
		Mailjet: MailjetConfig{
			APIKey:      getEnv("MAILJET_API_KEY", ""),
			SecretKey:   getEnv("MAILJET_SECRET_KEY", ""),
			BaseURL:     strings.TrimRight(getEnv("MAILJET_API_BASE_URL", "https://api.mailjet.com"), "/"),
			HTTPTimeout: getDuration("MAILJET_HTTP_TIMEOUT", 10*time.Second),
		},
		Mailrelay: MailrelayConfig{
			APIKey:      getEnv("MAILRELAY_API_KEY", ""),
			BaseURL:     strings.TrimRight(getEnv("MAILRELAY_API_BASE_URL", ""), "/"),
			HTTPTimeout: getDuration("MAILRELAY_HTTP_TIMEOUT", 10*time.Second),
		},
		SMTP: SMTPConfig{
			Host:     getEnv("SMTP_HOST", "smtp.mx.cloudflare.net"),
			Port:     getInt("SMTP_PORT", 465),
			Username: getEnv("SMTP_USERNAME", "api_token"),
			Password: getEnv("SMTP_PASSWORD", ""),
			TLSMode:  strings.ToLower(getEnv("SMTP_TLS_MODE", "implicit")),
			Timeout:  getDuration("SMTP_TIMEOUT", 10*time.Second),
		},
		FCM: FCMConfig{
			ProjectID:            getEnv("FCM_PROJECT_ID", ""),
			ClientEmail:          getEnv("FCM_CLIENT_EMAIL", ""),
			PrivateKey:           getEnv("FCM_PRIVATE_KEY", ""),
			ServiceAccountPath:   getEnv("FCM_SERVICE_ACCOUNT_PATH", ""),
			ServiceAccountJSON:   getEnv("FCM_SERVICE_ACCOUNT_JSON", ""),
			ServiceAccountBase64: getEnv("FCM_SERVICE_ACCOUNT_BASE64", ""),
			BaseURL:              strings.TrimRight(getEnv("FCM_API_BASE_URL", "https://fcm.googleapis.com"), "/"),
			TokenURL:             getEnv("FCM_TOKEN_URL", "https://oauth2.googleapis.com/token"),
			HTTPTimeout:          getDuration("FCM_HTTP_TIMEOUT", 10*time.Second),
		},
		Templates: TemplatesConfig{
			Dir: getEnv("TEMPLATES_DIR", ""),
		},
		Broker: BrokerConfig{
			Driver:                      strings.ToLower(getEnv("BROKER_DRIVER", "memory")),
			Concurrency:                 getInt("WORKER_CONCURRENCY", 4),
			BulkConcurrency:             getInt("BULK_WORKER_CONCURRENCY", 15),
			BufferSize:                  getInt("QUEUE_BUFFER_SIZE", 256),
			MaxRetries:                  getInt("RETRY_MAX_ATTEMPTS", 3),
			InitialBackoff:              getDuration("RETRY_INITIAL_BACKOFF", 500*time.Millisecond),
			MaxBackoff:                  getDuration("RETRY_MAX_BACKOFF", 10*time.Second),
			IdempotencyTTL:              getDuration("IDEMPOTENCY_TTL", 24*time.Hour),
			RateLimitDeferThreshold:     getInt("RATE_LIMIT_DEFER_THRESHOLD", 3),
			RateLimitDeferTemplates:     getLowerCSVOrDefault("RATE_LIMIT_DEFER_TEMPLATES", []string{"promotion", "pazlo_promotion", "campaign"}),
			RateLimitDeferNextDayHourUT: getInt("RATE_LIMIT_DEFER_NEXT_DAY_HOUR_UTC", 1),
		},
		RateLimit: RateLimitConfig{
			Enabled:                        getBool("RATE_LIMIT_ENABLED", true),
			RPS:                            getFloat("RATE_LIMIT_RPS", 50),
			Burst:                          getInt("RATE_LIMIT_BURST", 100),
			ProviderRPS:                    getFloat("PROVIDER_RATE_LIMIT_RPS", 8),
			ProviderBurst:                  getInt("PROVIDER_RATE_LIMIT_BURST", 2),
			ProviderQuotaCooldown:          getDuration("PROVIDER_QUOTA_COOLDOWN", 30*time.Minute),
			ProviderDailyQuotaLockMidnight: getBool("PROVIDER_DAILY_QUOTA_LOCK_MIDNIGHT", true),
		},
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks critical configuration invariants at startup.
func (c Config) Validate() error {
	for _, provider := range c.Email.EffectiveProviders() {
		switch provider {
		case "cloudflare":
			if c.Cloudflare.AccountID == "" {
				return fmt.Errorf("CLOUDFLARE_ACCOUNT_ID is required when using cloudflare provider")
			}
			if strings.Contains(c.Cloudflare.AccountID, "@") {
				return fmt.Errorf("CLOUDFLARE_ACCOUNT_ID must be your 32-char hex Cloudflare Account ID, not an email address")
			}
			if c.Cloudflare.APIToken == "" {
				return fmt.Errorf("CLOUDFLARE_API_TOKEN is required when using cloudflare provider")
			}
		case "resend":
			if c.Resend.APIKey == "" {
				return fmt.Errorf("RESEND_API_KEY is required when using resend provider")
			}
		case "mailjet":
			if c.Mailjet.APIKey == "" || c.Mailjet.SecretKey == "" {
				return fmt.Errorf("MAILJET_API_KEY and MAILJET_SECRET_KEY are required when using mailjet provider")
			}
		case "mailrelay":
			if c.Mailrelay.APIKey == "" || c.Mailrelay.BaseURL == "" {
				return fmt.Errorf("MAILRELAY_API_KEY and MAILRELAY_API_BASE_URL are required when using mailrelay provider")
			}
		case "smtp":
			if c.SMTP.Host == "" {
				return fmt.Errorf("SMTP_HOST is required when using smtp provider")
			}
			if c.SMTP.Port <= 0 || c.SMTP.Port > 65535 {
				return fmt.Errorf("SMTP_PORT must be between 1 and 65535")
			}
			switch c.SMTP.TLSMode {
			case "implicit", "starttls", "none":
			default:
				return fmt.Errorf("unsupported SMTP_TLS_MODE %q (allowed: implicit, starttls, none)", c.SMTP.TLSMode)
			}
		case "log":
			// Dry-run logger provider requires no credentials.
		default:
			return fmt.Errorf("unsupported email provider %q (allowed: cloudflare, resend, mailjet, mailrelay, smtp, log)", provider)
		}
	}

	if c.App.Env == "production" && len(c.Auth.APIKeys) == 0 {
		return fmt.Errorf("API_KEYS must be configured in production")
	}
	switch c.Broker.Driver {
	case "memory", "river":
	default:
		return fmt.Errorf("unsupported BROKER_DRIVER %q (allowed: memory, river)", c.Broker.Driver)
	}
	if c.Broker.Driver == "river" && c.Database.URL == "" {
		return fmt.Errorf("DATABASE_URL is required when BROKER_DRIVER=river")
	}
	if c.Broker.Concurrency < 1 {
		return fmt.Errorf("WORKER_CONCURRENCY must be >= 1")
	}
	if c.Broker.MaxRetries < 1 {
		return fmt.Errorf("RETRY_MAX_ATTEMPTS must be >= 1")
	}
	return nil
}

// loadDotEnv parses a simple KEY=VALUE .env file without overriding existing OS env vars.
func loadDotEnv(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.Trim(strings.TrimSpace(v), `"'`)
		if k != "" {
			if _, exists := os.LookupEnv(k); !exists {
				_ = os.Setenv(k, v)
			}
		}
	}
	return scanner.Err()
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return fallback
}

func getInt(key string, fallback int) int {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return fallback
	}
	return parsed
}

func getDuration(key string, fallback time.Duration) time.Duration {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(strings.TrimSpace(v))
	if err != nil {
		return fallback
	}
	return parsed
}

func getFloat(key string, fallback float64) float64 {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback
	}
	parsed, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if err != nil {
		return fallback
	}
	return parsed
}

func getBool(key string, fallback bool) bool {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(strings.TrimSpace(v))
	if err != nil {
		return fallback
	}
	return parsed
}

func getCSV(key string) []string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return nil
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func getLowerCSV(key string) []string {
	items := getCSV(key)
	for i := range items {
		items[i] = strings.ToLower(items[i])
	}
	return items
}

func getLowerCSVOrDefault(key string, fallback []string) []string {
	if _, ok := os.LookupEnv(key); !ok {
		return append([]string(nil), fallback...)
	}
	return getLowerCSV(key)
}
