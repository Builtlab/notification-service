package broker

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

// SendNotificationArgs is the River job payload for delivering a notification.
type SendNotificationArgs struct {
	Notification domain.Notification `json:"notification"`
}

func (SendNotificationArgs) Kind() string { return "notification_send" }

// AttemptHandler processes a single delivery attempt managed by River's retry scheduler.
type AttemptHandler func(ctx context.Context, n domain.Notification, attempt, maxAttempts int) error

// RateLimitDeferPolicy controls deferring matching (e.g. promotion) notifications
// to the next day after more than MaxConsecutive429 consecutive HTTP 429 responses.
type RateLimitDeferPolicy struct {
	MaxConsecutive429 int      // e.g. 3 -> defer on the 4th consecutive 429; <= 0 disables deferral
	Templates         []string // case-insensitive template keywords/names (e.g. "promotion", "campaign")
	NextDayHourUTC    int      // UTC hour for next-day delivery (0-23, default 1 = 08:00 GMT+7)
}

const (
	// QueueEmailBulk isolates promotion/campaign traffic from high-priority transactional emails (otp, welcome).
	QueueEmailBulk = "email_bulk"
)

// RiverConfig configures the PostgreSQL-backed River job queue broker.
type RiverConfig struct {
	Pool                 *pgxpool.Pool
	Concurrency          int
	BulkConcurrency      int
	MaxAttempts          int
	AutoMigrate          bool
	RateLimitDeferPolicy RateLimitDeferPolicy
}

// RiverBroker implements Publisher and Consumer using River on PostgreSQL.
// It provides per-channel queues (email, fcm, sms), scheduled delivery, non-blocking retries,
// and immediate cancellation of non-retryable failures via river.JobCancel.
type RiverBroker struct {
	pool    *pgxpool.Pool
	cfg     RiverConfig
	log     *slog.Logger
	client  *river.Client[pgx.Tx]
	worker  *notificationWorker
	mu      sync.Mutex
	started bool
	closed  bool
}

type notificationWorker struct {
	river.WorkerDefaults[SendNotificationArgs]

	mu             sync.RWMutex
	handler        Handler
	attemptHandler AttemptHandler
	deferPolicy    RateLimitDeferPolicy
	consecutive429 map[string]int
	nowFn          func() time.Time
	log            *slog.Logger
}

func (w *notificationWorker) setDeferPolicy(p RateLimitDeferPolicy) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.deferPolicy = p
}

func (w *notificationWorker) record429AndComputeSnooze(n domain.Notification, defaultSnooze time.Duration) (time.Duration, bool, int) {
	key := n.ID
	if key == "" {
		return defaultSnooze, false, 1
	}

	w.mu.Lock()
	if w.consecutive429 == nil {
		w.consecutive429 = make(map[string]int)
	}
	w.consecutive429[key]++
	count := w.consecutive429[key]
	policy := w.deferPolicy
	nowFn := w.nowFn
	if nowFn == nil {
		nowFn = time.Now
	}

	if policy.MaxConsecutive429 > 0 && count > policy.MaxConsecutive429 && matchesDeferTemplate(n.Template, policy.Templates) {
		delete(w.consecutive429, key)
		w.mu.Unlock()
		return nextDayDeferDuration(nowFn().UTC(), policy.NextDayHourUTC), true, count
	}
	w.mu.Unlock()
	return defaultSnooze, false, count
}

func (w *notificationWorker) clear429Counter(id string) {
	if id == "" {
		return
	}
	w.mu.Lock()
	delete(w.consecutive429, id)
	w.mu.Unlock()
}

func matchesDeferTemplate(templateName string, patterns []string) bool {
	name := strings.ToLower(strings.TrimSpace(templateName))
	if name == "" || len(patterns) == 0 {
		return false
	}
	for _, p := range patterns {
		p = strings.ToLower(strings.TrimSpace(p))
		if p == "" {
			continue
		}
		if name == p || strings.Contains(name, p) {
			return true
		}
	}
	return false
}

func nextDayDeferDuration(nowUTC time.Time, hourUTC int) time.Duration {
	if hourUTC < 0 || hourUTC > 23 {
		hourUTC = 1 // 08:00 GMT+7
	}
	tomorrow := time.Date(nowUTC.Year(), nowUTC.Month(), nowUTC.Day()+1, hourUTC, 0, 0, 0, time.UTC)
	// Add 0–5 min jitter to avoid thundering herd at next-day wakeup.
	jitter := time.Duration(rand.IntN(300)) * time.Second
	d := tomorrow.Sub(nowUTC) + jitter
	if d < time.Hour {
		d = 24*time.Hour + jitter
	}
	return d
}

func (w *notificationWorker) Work(ctx context.Context, job *river.Job[SendNotificationArgs]) error {
	w.mu.RLock()
	attemptFn := w.attemptHandler
	fallbackFn := w.handler
	w.mu.RUnlock()

	var err error
	if attemptFn != nil {
		err = attemptFn(ctx, job.Args.Notification, job.Attempt, job.MaxAttempts)
	} else if fallbackFn != nil {
		err = fallbackFn(ctx, job.Args.Notification)
	} else {
		return river.JobCancel(fmt.Errorf("notification worker handler not registered"))
	}

	if err == nil {
		w.clear429Counter(job.Args.Notification.ID)
		return nil
	}
	if snooze, ok := domain.RateLimitRetryAfter(err); ok {
		effectiveSnooze, deferred, count := w.record429AndComputeSnooze(job.Args.Notification, snooze)
		if deferred {
			w.log.Warn("deferring promotion notification to next day after consecutive 429s",
				"job_id", job.ID,
				"notification_id", job.Args.Notification.ID,
				"template", job.Args.Notification.Template,
				"consecutive_429", count,
				"defer_for", effectiveSnooze.Round(time.Second).String(),
				"scheduled_at", time.Now().UTC().Add(effectiveSnooze).Format(time.RFC3339),
			)
		} else {
			w.log.Warn("snoozing river job due to provider rate limit (429)",
				"job_id", job.ID,
				"notification_id", job.Args.Notification.ID,
				"channel", job.Args.Notification.Channel,
				"attempt", job.Attempt,
				"consecutive_429", count,
				"snooze", effectiveSnooze.String(),
				"error", err,
			)
		}
		return river.JobSnooze(effectiveSnooze)
	}
	w.clear429Counter(job.Args.Notification.ID)
	if !domain.IsRetryable(err) {
		w.log.Warn("cancelling river job due to permanent error",
			"job_id", job.ID,
			"notification_id", job.Args.Notification.ID,
			"channel", job.Args.Notification.Channel,
			"attempt", job.Attempt,
			"error", err,
		)
		return river.JobCancel(err)
	}
	return err
}

// NewRiverBroker runs River migrations (if enabled) and initializes the River client.
func NewRiverBroker(ctx context.Context, cfg RiverConfig, log *slog.Logger) (*RiverBroker, error) {
	if cfg.Pool == nil {
		return nil, fmt.Errorf("postgres pool is required for RiverBroker")
	}
	if cfg.Concurrency < 1 {
		cfg.Concurrency = 4
	}
	if cfg.BulkConcurrency < 1 {
		cfg.BulkConcurrency = max(cfg.Concurrency, 15)
	}
	if cfg.MaxAttempts < 1 {
		cfg.MaxAttempts = 3
	}
	if log == nil {
		log = slog.Default()
	}

	driver := riverpgxv5.New(cfg.Pool)

	if cfg.AutoMigrate {
		migrator, err := rivermigrate.New(driver, nil)
		if err != nil {
			return nil, fmt.Errorf("init river migrator: %w", err)
		}
		if _, err := migrator.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
			return nil, fmt.Errorf("run river migrations: %w", err)
		}
	}

	worker := &notificationWorker{
		log:            log,
		deferPolicy:    cfg.RateLimitDeferPolicy,
		consecutive429: make(map[string]int),
	}
	workers := river.NewWorkers()
	river.AddWorker(workers, worker)

	client, err := river.NewClient(driver, &river.Config{
		Logger:  log,
		Workers: workers,
		Queues: map[string]river.QueueConfig{
			river.QueueDefault:          {MaxWorkers: cfg.Concurrency},
			string(domain.ChannelEmail): {MaxWorkers: cfg.Concurrency},
			QueueEmailBulk:              {MaxWorkers: cfg.BulkConcurrency},
			string(domain.ChannelFCM):   {MaxWorkers: cfg.Concurrency},
			string(domain.ChannelSMS):   {MaxWorkers: cfg.Concurrency},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("create river client: %w", err)
	}

	return &RiverBroker{
		pool:   cfg.Pool,
		cfg:    cfg,
		log:    log,
		client: client,
		worker: worker,
	}, nil
}

// SetAttemptHandler configures a single-attempt handler so River owns retry scheduling and backoff.
func (b *RiverBroker) SetAttemptHandler(fn AttemptHandler) {
	b.worker.mu.Lock()
	defer b.worker.mu.Unlock()
	b.worker.attemptHandler = fn
}

// SetRateLimitDeferPolicy hot-updates the consecutive-429 next-day deferral policy.
func (b *RiverBroker) SetRateLimitDeferPolicy(p RateLimitDeferPolicy) {
	b.worker.setDeferPolicy(p)
}

// Publish inserts a notification job into the channel-specific River queue.
// Promotion/campaign/bulk emails are automatically routed to email_bulk so transactional
// emails (otp, reset_password, welcome) stay unblocked on the priority email queue.
func (b *RiverBroker) Publish(ctx context.Context, n domain.Notification) error {
	queue := string(n.Channel)
	if queue == "" {
		queue = river.QueueDefault
	}
	if n.Channel == domain.ChannelEmail && b.isBulkEmail(n) {
		queue = QueueEmailBulk
	}
	opts := &river.InsertOpts{
		Queue:       queue,
		MaxAttempts: b.cfg.MaxAttempts,
	}
	if n.ScheduledAt != nil && !n.ScheduledAt.IsZero() {
		opts.ScheduledAt = n.ScheduledAt.UTC()
	}

	_, err := b.client.Insert(ctx, SendNotificationArgs{Notification: n}, opts)
	if err != nil {
		return fmt.Errorf("insert river job: %w", err)
	}
	return nil
}

func (b *RiverBroker) isBulkEmail(n domain.Notification) bool {
	if n.Metadata != nil && strings.EqualFold(strings.TrimSpace(n.Metadata["priority"]), "bulk") {
		return true
	}
	b.worker.mu.RLock()
	patterns := b.worker.deferPolicy.Templates
	b.worker.mu.RUnlock()
	return matchesDeferTemplate(n.Template, patterns)
}

// Start begins fetching and executing River jobs across all configured channel queues.
func (b *RiverBroker) Start(ctx context.Context, handler Handler) error {
	b.mu.Lock()
	if b.started {
		b.mu.Unlock()
		return nil
	}
	b.started = true
	b.mu.Unlock()

	b.worker.mu.Lock()
	b.worker.handler = handler
	b.worker.mu.Unlock()

	return b.client.Start(ctx)
}

// Close gracefully stops River workers and waits for in-flight jobs to finish.
func (b *RiverBroker) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	started := b.started
	b.mu.Unlock()

	if !started {
		return nil
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return b.client.Stop(stopCtx)
}
