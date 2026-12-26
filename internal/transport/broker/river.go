package broker

import (
	"context"
	"fmt"
	"log/slog"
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

// RiverConfig configures the PostgreSQL-backed River job queue broker.
type RiverConfig struct {
	Pool        *pgxpool.Pool
	Concurrency int
	MaxAttempts int
	AutoMigrate bool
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
	log            *slog.Logger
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
		return nil
	}
	if snooze, ok := domain.RateLimitRetryAfter(err); ok {
		w.log.Warn("snoozing river job due to provider rate limit (429)",
			"job_id", job.ID,
			"notification_id", job.Args.Notification.ID,
			"channel", job.Args.Notification.Channel,
			"attempt", job.Attempt,
			"snooze", snooze.String(),
			"error", err,
		)
		return river.JobSnooze(snooze)
	}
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

	worker := &notificationWorker{log: log}
	workers := river.NewWorkers()
	river.AddWorker(workers, worker)

	client, err := river.NewClient(driver, &river.Config{
		Logger:  log,
		Workers: workers,
		Queues: map[string]river.QueueConfig{
			river.QueueDefault:          {MaxWorkers: cfg.Concurrency},
			string(domain.ChannelEmail): {MaxWorkers: cfg.Concurrency},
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

// Publish inserts a notification job into the channel-specific River queue.
func (b *RiverBroker) Publish(ctx context.Context, n domain.Notification) error {
	queue := string(n.Channel)
	if queue == "" {
		queue = river.QueueDefault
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
