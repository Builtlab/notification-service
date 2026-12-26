package domain

import (
	"errors"
	"fmt"
	"net/http"
	"time"
)

var (
	ErrInvalidInput          = errors.New("invalid notification input")
	ErrUnsupportedChannel    = errors.New("unsupported notification channel")
	ErrProviderNotConfigured = errors.New("channel provider not configured")
	ErrTemplateNotFound      = errors.New("notification template not found")
	ErrTemplateRender        = errors.New("notification template render failed")
	ErrNotificationNotFound  = errors.New("notification not found")
	ErrQueueFull             = errors.New("notification queue is full")
	ErrRetryNotAllowed       = errors.New("notification cannot be retried")
)

// DeliveryError wraps provider delivery failures with retry classification.
// Permanent errors (4xx, invalid recipient, auth failure) should go straight to DLQ,
// whereas retryable errors (429, 5xx, network timeouts) should be retried with backoff.
type DeliveryError struct {
	Provider   string
	StatusCode int
	Retryable  bool
	RetryAfter time.Duration
	Err        error
}

func (e *DeliveryError) Error() string {
	if e.StatusCode > 0 {
		return fmt.Sprintf("provider %s failed (status=%d, retryable=%t): %v", e.Provider, e.StatusCode, e.Retryable, e.Err)
	}
	return fmt.Sprintf("provider %s failed (retryable=%t): %v", e.Provider, e.Retryable, e.Err)
}

func (e *DeliveryError) Unwrap() error {
	return e.Err
}

// IsRetryable reports whether an error should be retried by the dispatcher or broker consumer.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	var de *DeliveryError
	if errors.As(err, &de) {
		return de.Retryable
	}
	return false
}

// RateLimitRetryAfter reports whether err is a provider HTTP 429 rate-limit error
// and returns the recommended snooze duration before trying again.
func RateLimitRetryAfter(err error) (time.Duration, bool) {
	if err == nil {
		return 0, false
	}
	var de *DeliveryError
	if !errors.As(err, &de) || de.StatusCode != http.StatusTooManyRequests || !de.Retryable {
		return 0, false
	}
	d := de.RetryAfter
	if d < 2*time.Second {
		d = 2 * time.Second
	}
	if d > 60*time.Second {
		d = 60 * time.Second
	}
	return d, true
}
