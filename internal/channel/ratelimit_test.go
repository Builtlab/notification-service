package channel

import (
	"context"
	"testing"
	"time"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

type noopSender struct{}

func (noopSender) Channel() domain.Channel { return domain.ChannelEmail }
func (noopSender) Name() string            { return "noop" }
func (noopSender) Send(_ context.Context, msg domain.RenderedMessage) (domain.SendResult, error) {
	return domain.SendResult{NotificationID: msg.NotificationID, Status: domain.StatusSent}, nil
}

func TestRateLimitedSender_PacesOutboundCalls(t *testing.T) {
	s := WrapWithRateLimit(noopSender{}, 50, 1) // 1 burst, 50 rps -> ~20ms spacing

	start := time.Now()
	for i := 0; i < 3; i++ {
		if _, err := s.Send(context.Background(), domain.RenderedMessage{NotificationID: "n"}); err != nil {
			t.Fatalf("Send %d error = %v", i, err)
		}
	}
	if elapsed := time.Since(start); elapsed < 30*time.Millisecond {
		t.Fatalf("expected outbound pacing >= 30ms for 3 calls at 50rps/burst=1, got %v", elapsed)
	}
}
