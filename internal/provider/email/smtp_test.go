package email

import (
	"strings"
	"testing"

	"github.com/QuDaMyker/notification-service/internal/domain"
)

func TestBuildMIMEMessage_MultipartAndHeaderSanitization(t *testing.T) {
	raw, msgID, err := buildMIMEMessage("App <no-reply@example.com>", domain.RenderedMessage{
		Recipient: domain.Recipient{
			Email:   "user@example.com",
			ReplyTo: "support@example.com",
		},
		Subject:  "Welcome\r\nBcc: evil@attacker.com",
		BodyText: "Hello text",
		BodyHTML: "<h1>Hello HTML</h1>",
	})
	if err != nil {
		t.Fatalf("buildMIMEMessage() error = %v", err)
	}
	if !strings.HasPrefix(msgID, "<") {
		t.Errorf("invalid messageID: %q", msgID)
	}

	s := string(raw)
	if strings.Contains(s, "\r\nBcc: evil@attacker.com") {
		t.Fatalf("header injection was not sanitized")
	}
	if !strings.Contains(s, "multipart/alternative") {
		t.Errorf("expected multipart/alternative header")
	}
	if !strings.Contains(s, "Hello text") || !strings.Contains(s, "<h1>Hello HTML</h1>") {
		t.Errorf("missing text or html part")
	}
}
