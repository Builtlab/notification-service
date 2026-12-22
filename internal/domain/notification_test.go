package domain

import (
	"errors"
	"testing"
)

func TestNotification_Validate(t *testing.T) {
	tests := []struct {
		name    string
		notif   Notification
		wantErr error
	}{
		{
			name: "valid template email",
			notif: Notification{
				Channel:   ChannelEmail,
				Recipient: Recipient{Email: "user@example.com"},
				Template:  "welcome",
			},
			wantErr: nil,
		},
		{
			name: "valid raw email",
			notif: Notification{
				Channel:   ChannelEmail,
				Recipient: Recipient{Email: "user@example.com"},
				Subject:   "Hello",
				BodyText:  "World",
			},
			wantErr: nil,
		},
		{
			name: "unsupported channel",
			notif: Notification{
				Channel:   Channel("pigeon"),
				Recipient: Recipient{Email: "user@example.com"},
				Template:  "welcome",
			},
			wantErr: ErrUnsupportedChannel,
		},
		{
			name: "invalid email address",
			notif: Notification{
				Channel:   ChannelEmail,
				Recipient: Recipient{Email: "not-an-email"},
				Template:  "welcome",
			},
			wantErr: ErrInvalidInput,
		},
		{
			name: "raw email missing subject",
			notif: Notification{
				Channel:   ChannelEmail,
				Recipient: Recipient{Email: "user@example.com"},
				BodyText:  "Body without subject",
			},
			wantErr: ErrInvalidInput,
		},
		{
			name: "fcm missing device token",
			notif: Notification{
				Channel:  ChannelFCM,
				BodyText: "Push body",
			},
			wantErr: ErrInvalidInput,
		},
		{
			name: "sms valid",
			notif: Notification{
				Channel:   ChannelSMS,
				Recipient: Recipient{Phone: "+84901234567"},
				BodyText:  "Your OTP is 123456",
			},
			wantErr: nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.notif.Validate()
			if tc.wantErr == nil && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected error %v, got %v", tc.wantErr, err)
			}
		})
	}
}
