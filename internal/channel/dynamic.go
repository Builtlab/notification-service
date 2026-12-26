package channel

import (
	"context"
	"sync"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

// DynamicSender wraps a hot-swappable channel.Sender so provider chains can be
// reconfigured at runtime from configuration_data without restarting the server.
type DynamicSender struct {
	mu      sync.RWMutex
	channel domain.Channel
	current Sender
	names   []string
}

func NewDynamicSender(ch domain.Channel, initial Sender, providerNames []string) *DynamicSender {
	return &DynamicSender{
		channel: ch,
		current: initial,
		names:   append([]string(nil), providerNames...),
	}
}

func (d *DynamicSender) Channel() domain.Channel { return d.channel }

func (d *DynamicSender) Name() string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.current == nil {
		return "unconfigured"
	}
	return d.current.Name()
}

func (d *DynamicSender) ActiveProviders() []string {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return append([]string(nil), d.names...)
}

func (d *DynamicSender) Swap(next Sender, providerNames []string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.current = next
	d.names = append([]string(nil), providerNames...)
}

func (d *DynamicSender) Send(ctx context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	d.mu.RLock()
	s := d.current
	d.mu.RUnlock()
	if s == nil {
		return domain.SendResult{}, domain.ErrProviderNotConfigured
	}
	return s.Send(ctx, msg)
}

func (d *DynamicSender) MaxBatchSize() int {
	d.mu.RLock()
	s := d.current
	d.mu.RUnlock()
	if bs, ok := s.(BatchSender); ok {
		return bs.MaxBatchSize()
	}
	return 1
}

func (d *DynamicSender) SendBatch(ctx context.Context, msgs []domain.RenderedMessage) ([]domain.SendResult, []error) {
	d.mu.RLock()
	s := d.current
	d.mu.RUnlock()
	if s == nil {
		errs := make([]error, len(msgs))
		for i := range errs {
			errs[i] = domain.ErrProviderNotConfigured
		}
		return make([]domain.SendResult, len(msgs)), errs
	}
	if bs, ok := s.(BatchSender); ok {
		return bs.SendBatch(ctx, msgs)
	}
	results := make([]domain.SendResult, len(msgs))
	errs := make([]error, len(msgs))
	for i, m := range msgs {
		results[i], errs[i] = s.Send(ctx, m)
	}
	return results, errs
}
