package broker

import (
	"context"
	"encoding/json"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

// Envelope is the canonical wire format for message brokers (RabbitMQ / Kafka).
// Keeping a versioned envelope allows producers in any language to publish notification events safely.
type Envelope struct {
	EventID      string              `json:"event_id"`
	Version      string              `json:"version"`
	Topic        string              `json:"topic"`
	Timestamp    time.Time           `json:"timestamp"`
	Notification domain.Notification `json:"notification"`
}

// MarshalEnvelope wraps a Notification into a versioned JSON broker payload.
func MarshalEnvelope(n domain.Notification) ([]byte, error) {
	env := Envelope{
		EventID:      n.ID,
		Version:      "v1",
		Topic:        TopicForChannel(n.Channel),
		Timestamp:    time.Now().UTC(),
		Notification: n,
	}
	return json.Marshal(env)
}

// UnmarshalEnvelope decodes a broker message back into a domain.Notification.
// Accepts either a full Envelope or a raw domain.Notification payload for convenience.
func UnmarshalEnvelope(data []byte) (domain.Notification, error) {
	var env Envelope
	if err := json.Unmarshal(data, &env); err == nil && env.Notification.Channel != "" {
		return env.Notification, nil
	}
	var n domain.Notification
	if err := json.Unmarshal(data, &n); err != nil {
		return domain.Notification{}, err
	}
	return n, nil
}

// TopicForChannel returns the conventional routing key / topic name for a channel:
// e.g. "notifications.email", "notifications.fcm", "notifications.sms".
func TopicForChannel(ch domain.Channel) string {
	return "notifications." + string(ch)
}

// Handler processes a notification consumed from a broker.
type Handler func(ctx context.Context, n domain.Notification) error

// Publisher enqueues notifications for asynchronous processing.
// Implementations: MemoryBroker (built-in), RabbitMQPublisher, KafkaProducer.
type Publisher interface {
	Publish(ctx context.Context, n domain.Notification) error
}

// Consumer subscribes to a broker and delivers messages to a Handler.
// Implementations: MemoryBroker (built-in), RabbitMQConsumer, KafkaConsumer.
type Consumer interface {
	Start(ctx context.Context, handler Handler) error
	Close() error
}
