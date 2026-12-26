package channel

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

// Sender delivers a rendered notification over a specific channel (email, fcm, sms, etc.).
type Sender interface {
	Channel() domain.Channel
	Name() string
	Send(ctx context.Context, msg domain.RenderedMessage) (domain.SendResult, error)
}

// BatchSender is optionally implemented by providers that support sending multiple
// messages in a single upstream API request (e.g. Resend /emails/batch, Mailjet v3.1).
type BatchSender interface {
	Sender
	MaxBatchSize() int
	SendBatch(ctx context.Context, msgs []domain.RenderedMessage) ([]domain.SendResult, []error)
}

// Registry maps each domain.Channel to its active Sender implementation.
type Registry struct {
	mu      sync.RWMutex
	senders map[domain.Channel]Sender
}

// NewRegistry creates an empty channel registry.
func NewRegistry() *Registry {
	return &Registry{
		senders: make(map[domain.Channel]Sender),
	}
}

// Register binds a Sender to its declared channel.
func (r *Registry) Register(s Sender) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.senders[s.Channel()] = s
}

// Get retrieves the Sender for the given channel.
func (r *Registry) Get(ch domain.Channel) (Sender, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s, ok := r.senders[ch]
	if !ok {
		return nil, fmt.Errorf("%w: %s", domain.ErrProviderNotConfigured, ch)
	}
	return s, nil
}

// Channels returns a sorted list of currently registered channels.
func (r *Registry) Channels() []domain.Channel {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]domain.Channel, 0, len(r.senders))
	for ch := range r.senders {
		out = append(out, ch)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
