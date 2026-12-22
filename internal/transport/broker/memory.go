package broker

import (
	"context"
	"log/slog"
	"sync"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

// MemoryBroker is an in-process buffered worker pool implementing Publisher and Consumer.
// It enables async HTTP delivery (202 Accepted) immediately without external infrastructure,
// and mirrors the exact Consumer/Publisher contracts used when migrating to RabbitMQ or Kafka.
type MemoryBroker struct {
	queue       chan domain.Notification
	concurrency int
	log         *slog.Logger

	mu      sync.Mutex
	started bool
	closed  bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewMemoryBroker creates an in-memory broker with the given worker count and buffer capacity.
func NewMemoryBroker(concurrency, bufferSize int, log *slog.Logger) *MemoryBroker {
	if concurrency < 1 {
		concurrency = 1
	}
	if bufferSize < 1 {
		bufferSize = 64
	}
	if log == nil {
		log = slog.Default()
	}
	return &MemoryBroker{
		queue:       make(chan domain.Notification, bufferSize),
		concurrency: concurrency,
		log:         log,
	}
}

// Publish enqueues a notification without blocking if buffer capacity is available.
func (b *MemoryBroker) Publish(ctx context.Context, n domain.Notification) error {
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if closed {
		return domain.ErrQueueFull
	}

	select {
	case b.queue <- n:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	default:
		return domain.ErrQueueFull
	}
}

// Start spawns worker goroutines that invoke handler for each queued notification.
func (b *MemoryBroker) Start(ctx context.Context, handler Handler) error {
	b.mu.Lock()
	if b.started {
		b.mu.Unlock()
		return nil
	}
	b.started = true
	workerCtx, cancel := context.WithCancel(ctx)
	b.cancel = cancel
	b.mu.Unlock()

	for i := 0; i < b.concurrency; i++ {
		b.wg.Add(1)
		go b.worker(workerCtx, i+1, handler)
	}
	return nil
}

func (b *MemoryBroker) worker(ctx context.Context, workerID int, handler Handler) {
	defer b.wg.Done()
	for n := range b.queue {
		if err := handler(ctx, n); err != nil {
			b.log.Error("broker message moved to DLQ",
				"worker_id", workerID,
				"notification_id", n.ID,
				"channel", n.Channel,
				"topic", TopicForChannel(n.Channel),
				"error", err,
			)
		}
	}
}

// Close stops accepting new publications and drains all in-flight and buffered messages.
func (b *MemoryBroker) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	close(b.queue)
	cancel := b.cancel
	b.mu.Unlock()

	b.wg.Wait()
	if cancel != nil {
		cancel()
	}
	return nil
}
