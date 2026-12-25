package waweb

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

func TestNormalizePhoneDigits(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"+91 98765-43210", "919876543210"},
		{"(415) 555-2671", "4155552671"},
		{"919016203257", "919016203257"},
		{"abc", ""},
	}
	for _, tc := range cases {
		if got := NormalizePhoneDigits(tc.in); got != tc.want {
			t.Errorf("NormalizePhoneDigits(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestNormalizeTargetJID(t *testing.T) {
	jid, err := NormalizeTargetJID("+91 90162 03257")
	if err != nil {
		t.Fatalf("expected valid phone to succeed: %v", err)
	}
	if jid.User != "919016203257" || jid.Server != types.DefaultUserServer {
		t.Fatalf("unexpected JID: %v", jid)
	}

	explicit, err := NormalizeTargetJID("919016203257:2@s.whatsapp.net")
	if err != nil {
		t.Fatalf("expected explicit JID to succeed: %v", err)
	}
	if explicit.String() != "919016203257@s.whatsapp.net" {
		t.Fatalf("expected non-AD JID, got %s", explicit.String())
	}

	if _, err := NormalizeTargetJID("123"); err == nil {
		t.Fatal("expected short phone number to return error")
	}
}

func TestExtractIncomingFields(t *testing.T) {
	// Plain text message
	ev, dl, ok := extractIncomingFields(&waE2E.Message{
		Conversation: proto.String("hello world"),
	})
	if !ok || dl != nil || ev.MessageType != "text" || ev.TextBody != "hello world" {
		t.Fatalf("unexpected text extraction: ok=%v ev=%+v", ok, ev)
	}

	// Extended text inside ephemeral wrapper with reply context
	ev, dl, ok = extractIncomingFields(&waE2E.Message{
		EphemeralMessage: &waE2E.FutureProofMessage{
			Message: &waE2E.Message{
				ExtendedTextMessage: &waE2E.ExtendedTextMessage{
					Text:        proto.String("reply body"),
					ContextInfo: &waE2E.ContextInfo{StanzaID: proto.String("WAMID_ORIG")},
				},
			},
		},
	})
	if !ok || dl != nil || ev.MessageType != "text" || ev.TextBody != "reply body" || ev.ReplyToMessageID != "WAMID_ORIG" {
		t.Fatalf("unexpected wrapped reply extraction: ok=%v ev=%+v", ok, ev)
	}

	// Reaction message
	ev, dl, ok = extractIncomingFields(&waE2E.Message{
		ReactionMessage: &waE2E.ReactionMessage{
			Text: proto.String("👍"),
			Key:  &waCommon.MessageKey{ID: proto.String("MSG_1")},
		},
	})
	if !ok || dl != nil || ev.MessageType != "reaction" || ev.ReactionEmoji != "👍" || ev.ReactionTargetID != "MSG_1" {
		t.Fatalf("unexpected reaction extraction: ok=%v ev=%+v", ok, ev)
	}

	// Location message
	lat := 23.0225
	lng := 72.5714
	ev, dl, ok = extractIncomingFields(&waE2E.Message{
		LocationMessage: &waE2E.LocationMessage{
			DegreesLatitude:  &lat,
			DegreesLongitude: &lng,
			Name:             proto.String("Office"),
		},
	})
	if !ok || dl != nil || ev.MessageType != "location" || !strings.Contains(ev.TextBody, `"Office"`) {
		t.Fatalf("unexpected location extraction: ok=%v ev=%+v", ok, ev)
	}
}

func TestEncodeQRDataURL(t *testing.T) {
	url, err := encodeQRDataURL("sample-qr-payload")
	if err != nil {
		t.Fatalf("expected QR encoding to succeed: %v", err)
	}
	if !strings.HasPrefix(url, "data:image/png;base64,") {
		t.Fatalf("expected PNG data URL prefix, got %q", url[:min(len(url), 40)])
	}
}

func TestStartPairingValidation(t *testing.T) {
	mgr := &Manager{}
	id := uuid.New()

	if _, err := mgr.StartPairing(context.Background(), PairOptions{AccountID: id, Mode: "invalid"}); err == nil {
		t.Fatal("expected unsupported mode error")
	}
	if _, err := mgr.StartPairing(context.Background(), PairOptions{AccountID: id, Mode: PairModePhone, PhoneNumber: "123"}); err == nil {
		t.Fatal("expected phone validation error")
	}
	if _, err := mgr.StartPairing(context.Background(), PairOptions{AccountID: id, Mode: PairModeQR}); err == nil {
		t.Fatal("expected uninitialized container error")
	}
}

func TestRecentSentTracking(t *testing.T) {
	sess := newManagedSession(uuid.New(), "test")
	if sess.wasRecentlySentByApp("MSG-1") {
		t.Fatal("expected unknown ID not to be tracked")
	}
	sess.recordSentID("MSG-1")
	if !sess.wasRecentlySentByApp("MSG-1") {
		t.Fatal("expected recorded ID to be tracked")
	}
}
