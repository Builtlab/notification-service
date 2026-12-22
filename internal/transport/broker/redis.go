package broker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

// RedisConfig configures the Redis Streams broker.
type RedisConfig struct {
	Addr          string
	Password      string
	DB            int
	Stream        string
	DLQStream     string
	Group         string
	Consumer      string
	Concurrency   int
	MaxLen        int64
	BlockTimeout  time.Duration
	ClaimIdleTime time.Duration
}

// RedisBroker implements Publisher and Consumer using Redis Streams (XADD / XREADGROUP / XACK / XAUTOCLAIM).
// Failed messages after dispatcher retries are moved to DLQStream so they never block the consumer group.
type RedisBroker struct {
	client *redis.Client
	cfg    RedisConfig
	log    *slog.Logger

	mu      sync.Mutex
	started bool
	closed  bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewRedisBroker connects to Redis, verifies connectivity, and ensures the consumer group exists.
func NewRedisBroker(ctx context.Context, cfg RedisConfig, log *slog.Logger) (*RedisBroker, error) {
	if cfg.Addr == "" {
		cfg.Addr = "localhost:6379"
	}
	if cfg.Stream == "" {
		cfg.Stream = "notifications:stream"
	}
	if cfg.DLQStream == "" {
		cfg.DLQStream = "notifications:dlq"
	}
	if cfg.Group == "" {
		cfg.Group = "notification-workers"
	}
	if cfg.Consumer == "" {
		host, _ := os.Hostname()
		if host == "" {
			host = "worker"
		}
		cfg.Consumer = fmt.Sprintf("%s-%s", host, shortRandHex())
	}
	if cfg.Concurrency < 1 {
		cfg.Concurrency = 4
	}
	if cfg.MaxLen <= 0 {
		cfg.MaxLen = 100000
	}
	if cfg.BlockTimeout <= 0 {
		cfg.BlockTimeout = 2 * time.Second
	}
	if cfg.ClaimIdleTime <= 0 {
		cfg.ClaimIdleTime = 60 * time.Second
	}
	if log == nil {
		log = slog.Default()
	}

	client := redis.NewClient(&redis.Options{
		Addr:     cfg.Addr,
		Password: cfg.Password,
		DB:       cfg.DB,
	})

	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("ping redis %s: %w", cfg.Addr, err)
	}

	if err := client.XGroupCreateMkStream(ctx, cfg.Stream, cfg.Group, "$").Err(); err != nil {
		if !strings.Contains(err.Error(), "BUSYGROUP") {
			_ = client.Close()
			return nil, fmt.Errorf("create redis consumer group %s: %w", cfg.Group, err)
		}
	}

	return &RedisBroker{
		client: client,
		cfg:    cfg,
		log:    log,
	}, nil
}

// Ping verifies Redis connectivity.
func (b *RedisBroker) Ping(ctx context.Context) error {
	return b.client.Ping(ctx).Err()
}

// Publish appends a notification envelope to the Redis Stream.
func (b *RedisBroker) Publish(ctx context.Context, n domain.Notification) error {
	payload, err := MarshalEnvelope(n)
	if err != nil {
		return fmt.Errorf("marshal notification envelope: %w", err)
	}

	return b.client.XAdd(ctx, &redis.XAddArgs{
		Stream: b.cfg.Stream,
		MaxLen: b.cfg.MaxLen,
		Approx: true,
		Values: map[string]any{
			"notification_id": n.ID,
			"channel":         string(n.Channel),
			"topic":           TopicForChannel(n.Channel),
			"payload":         string(payload),
		},
	}).Err()
}

// Start launches consumer worker goroutines reading from the Redis Stream consumer group.
func (b *RedisBroker) Start(ctx context.Context, handler Handler) error {
	b.mu.Lock()
	if b.started {
		b.mu.Unlock()
		return nil
	}
	b.started = true
	workerCtx, cancel := context.WithCancel(ctx)
	b.cancel = cancel
	b.mu.Unlock()

	for i := 0; i < b.cfg.Concurrency; i++ {
		workerName := fmt.Sprintf("%s-%d", b.cfg.Consumer, i+1)
		b.wg.Add(1)
		go b.worker(workerCtx, workerName, handler)
	}

	// Reclaim orphaned pending messages from crashed consumers periodically.
	b.wg.Add(1)
	go b.reclaimLoop(workerCtx, handler)

	return nil
}

func (b *RedisBroker) worker(ctx context.Context, consumerName string, handler Handler) {
	defer b.wg.Done()

	for {
		if ctx.Err() != nil {
			return
		}

		streams, err := b.client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    b.cfg.Group,
			Consumer: consumerName,
			Streams:  []string{b.cfg.Stream, ">"},
			Count:    10,
			Block:    b.cfg.BlockTimeout,
		}).Result()

		if err != nil {
			if errors.Is(err, redis.Nil) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			b.log.Warn("redis XReadGroup error", "consumer", consumerName, "error", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}

		for _, stream := range streams {
			for _, msg := range stream.Messages {
				b.handleMessage(ctx, consumerName, msg, handler)
			}
		}
	}
}

func (b *RedisBroker) reclaimLoop(ctx context.Context, handler Handler) {
	defer b.wg.Done()
	ticker := time.NewTicker(b.cfg.ClaimIdleTime / 2)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			msgs, _, err := b.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
				Stream:   b.cfg.Stream,
				Group:    b.cfg.Group,
				Consumer: b.cfg.Consumer + "-reclaim",
				MinIdle:  b.cfg.ClaimIdleTime,
				Start:    "0-0",
				Count:    20,
			}).Result()
			if err != nil {
				if !errors.Is(err, context.Canceled) {
					b.log.Warn("redis XAutoClaim error", "error", err)
				}
				continue
			}
			for _, msg := range msgs {
				b.handleMessage(ctx, b.cfg.Consumer+"-reclaim", msg, handler)
			}
		}
	}
}

func (b *RedisBroker) handleMessage(ctx context.Context, consumerName string, msg redis.XMessage, handler Handler) {
	rawPayload, _ := msg.Values["payload"].(string)
	n, err := UnmarshalEnvelope([]byte(rawPayload))
	if err != nil {
		b.log.Error("invalid redis message payload, moving to DLQ",
			"stream_id", msg.ID,
			"consumer", consumerName,
			"error", err,
		)
		b.moveToDLQ(ctx, msg.ID, rawPayload, "unmarshal error: "+err.Error())
		_ = b.client.XAck(ctx, b.cfg.Stream, b.cfg.Group, msg.ID).Err()
		return
	}

	if err := handler(ctx, n); err != nil {
		b.log.Error("redis message processing failed, moving to DLQ",
			"stream_id", msg.ID,
			"notification_id", n.ID,
			"channel", n.Channel,
			"consumer", consumerName,
			"error", err,
		)
		b.moveToDLQ(ctx, msg.ID, rawPayload, err.Error())
	}

	if err := b.client.XAck(ctx, b.cfg.Stream, b.cfg.Group, msg.ID).Err(); err != nil {
		b.log.Warn("redis XAck failed", "stream_id", msg.ID, "error", err)
	}
}

func (b *RedisBroker) moveToDLQ(ctx context.Context, origID, payload, reason string) {
	dlqCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := b.client.XAdd(dlqCtx, &redis.XAddArgs{
		Stream: b.cfg.DLQStream,
		MaxLen: b.cfg.MaxLen,
		Approx: true,
		Values: map[string]any{
			"orig_stream_id": origID,
			"payload":        payload,
			"error":          reason,
			"failed_at":      time.Now().UTC().Format(time.RFC3339),
		},
	}).Err(); err != nil {
		b.log.Error("failed to push message to redis DLQ", "orig_stream_id", origID, "error", err)
	}
}

// Close stops all workers and closes the Redis connection.
func (b *RedisBroker) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	cancel := b.cancel
	b.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	b.wg.Wait()
	return b.client.Close()
}

func shortRandHex() string {
	buf := make([]byte, 4)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}
