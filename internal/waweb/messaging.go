package waweb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

func (m *Manager) handleClientEvent(sess *managedSession, cli *whatsmeow.Client, rawEvt any) {
	switch evt := rawEvt.(type) {
	case *events.PairSuccess:
		m.handlePairSuccessEvent(sess, cli, evt)
	case *events.Connected:
		m.handleConnectedEvent(sess, cli)
	case *events.Disconnected:
		m.handleDisconnectedEvent(sess, cli, "")
	case *events.StreamReplaced:
		m.handleDisconnectedEvent(sess, cli, "WhatsApp Web session was replaced by another connection")
	case *events.TemporaryBan:
		m.updateStatusError(sess, fmt.Errorf("WhatsApp temporarily restricted session (code %d)", evt.Code))
	case *events.LoggedOut:
		m.handleLoggedOutEvent(sess, cli, evt)
	case *events.Message:
		m.handleIncomingMessageEvent(sess, cli, evt)
	case *events.Receipt:
		m.handleReceiptEvent(sess, evt)
	}
}

func (m *Manager) handlePairSuccessEvent(sess *managedSession, cli *whatsmeow.Client, evt *events.PairSuccess) {
	jid := evt.ID
	pushName := evt.BusinessName
	if pushName == "" && cli.Store != nil {
		pushName = cli.Store.PushName
	}

	sess.mu.Lock()
	if sess.client != cli {
		sess.mu.Unlock()
		return
	}
	sess.pairCancel = nil
	sess.status.Status = StatusConnected
	sess.status.DeviceJID = jid.String()
	sess.status.PhoneNumber = jid.User
	sess.status.PushName = pushName
	sess.status.QRCode = ""
	sess.status.QRDataURL = ""
	sess.status.PairingCode = ""
	sess.status.ExpiresAt = nil
	sess.status.Error = ""
	sess.status.UpdatedAt = time.Now().UTC()
	snap := sess.status
	sess.mu.Unlock()

	m.log.Info("WhatsApp Web device paired successfully", "account_id", sess.accountID, "device_jid", snap.DeviceJID, "phone", snap.PhoneNumber)
	m.emitSessionStatus(snap)
}

func (m *Manager) handleConnectedEvent(sess *managedSession, cli *whatsmeow.Client) {
	if cli.Store == nil || cli.Store.ID == nil {
		return
	}
	jid := cli.Store.GetJID()

	sess.mu.Lock()
	if sess.client != cli {
		sess.mu.Unlock()
		return
	}
	sess.status.Status = StatusConnected
	sess.status.DeviceJID = jid.String()
	if jid.User != "" {
		sess.status.PhoneNumber = jid.User
	}
	if cli.Store.PushName != "" {
		sess.status.PushName = cli.Store.PushName
	}
	sess.status.QRCode = ""
	sess.status.QRDataURL = ""
	sess.status.PairingCode = ""
	sess.status.ExpiresAt = nil
	sess.status.Error = ""
	sess.status.UpdatedAt = time.Now().UTC()
	snap := sess.status
	sess.mu.Unlock()

	m.log.Info("WhatsApp Web session connected", "account_id", sess.accountID, "phone", snap.PhoneNumber)
	m.emitSessionStatus(snap)
}

func (m *Manager) handleDisconnectedEvent(sess *managedSession, cli *whatsmeow.Client, errMsg string) {
	sess.mu.Lock()
	if sess.client != cli || cli.Store == nil || cli.Store.ID == nil {
		sess.mu.Unlock()
		return
	}
	sess.status.Status = StatusDisconnected
	if errMsg != "" {
		sess.status.Error = errMsg
	}
	sess.status.UpdatedAt = time.Now().UTC()
	snap := sess.status
	sess.mu.Unlock()

	m.emitSessionStatus(snap)
}

func (m *Manager) handleLoggedOutEvent(sess *managedSession, cli *whatsmeow.Client, evt *events.LoggedOut) {
	reason := fmt.Sprintf("WhatsApp Web logged out (%s)", evt.Reason.String())

	sess.mu.Lock()
	if sess.client == cli {
		if sess.pairCancel != nil {
			sess.pairCancel()
			sess.pairCancel = nil
		}
		if sess.handlerID != 0 {
			cli.RemoveEventHandler(sess.handlerID)
			sess.handlerID = 0
		}
		sess.client = nil
	}
	sess.mu.Unlock()

	cli.Disconnect()
	if cli.Store != nil && cli.Store.ID != nil {
		_ = cli.Store.Delete(m.ctx)
	}

	m.setDisconnectedStatus(sess, StatusLoggedOut, reason)
	m.log.Warn("WhatsApp Web device logged out", "account_id", sess.accountID, "reason", evt.Reason.String())
}

func (m *Manager) handleIncomingMessageEvent(sess *managedSession, cli *whatsmeow.Client, evt *events.Message) {
	if evt == nil || isIgnoredChat(evt.Info.Chat, evt.Info.IsGroup) {
		return
	}

	// Skip duplicate echo for messages sent directly through Whatomate.
	if evt.Info.IsFromMe && sess.wasRecentlySentByApp(evt.Info.ID) {
		return
	}

	unwrapped := evt.Message
	if evt.RawMessage != nil && unwrapped == nil {
		evt.UnwrapRaw()
		unwrapped = evt.Message
	}
	if unwrapped == nil {
		return
	}

	contactPhone := m.resolveContactPhone(cli, evt)
	if contactPhone == "" {
		m.log.Debug("Skipping WhatsApp Web message without resolvable phone number", "account_id", sess.accountID, "chat", evt.Info.Chat.String())
		return
	}

	extracted, downloadable, ok := extractIncomingFields(unwrapped)
	if !ok {
		return
	}

	var mediaBytes []byte
	if downloadable != nil {
		dlCtx, cancel := context.WithTimeout(m.ctx, 45*time.Second)
		data, err := cli.Download(dlCtx, downloadable)
		cancel()
		if err != nil {
			m.log.Warn("Failed to download WhatsApp Web media", "account_id", sess.accountID, "message_id", evt.Info.ID, "error", err)
		} else {
			mediaBytes = data
		}
	}

	contactName := ""
	if !evt.Info.IsFromMe {
		contactName = evt.Info.PushName
	}

	extracted.AccountID = sess.accountID
	extracted.MessageID = evt.Info.ID
	extracted.ContactPhone = contactPhone
	extracted.ContactName = contactName
	extracted.IsFromMe = evt.Info.IsFromMe
	extracted.Timestamp = evt.Info.Timestamp
	extracted.MediaBytes = mediaBytes

	m.emitIncomingMessage(extracted)
}

func (m *Manager) handleReceiptEvent(sess *managedSession, evt *events.Receipt) {
	if evt == nil || isIgnoredChat(evt.Chat, evt.IsGroup) || len(evt.MessageIDs) == 0 {
		return
	}

	var status string
	switch evt.Type {
	case types.ReceiptTypeDelivered:
		status = "delivered"
	case types.ReceiptTypeRead, types.ReceiptTypeReadSelf, types.ReceiptTypePlayed, types.ReceiptTypePlayedSelf:
		status = "read"
	default:
		return
	}

	ids := make([]string, len(evt.MessageIDs))
	copy(ids, evt.MessageIDs)

	m.emitReceipt(ReceiptEvent{
		AccountID:  sess.accountID,
		MessageIDs: ids,
		Status:     status,
		Timestamp:  evt.Timestamp,
	})
}

func (m *Manager) resolveContactPhone(cli *whatsmeow.Client, evt *events.Message) string {
	primary := evt.Info.Sender
	alt := evt.Info.SenderAlt
	if evt.Info.IsFromMe {
		primary = evt.Info.Chat
		alt = evt.Info.RecipientAlt
	}

	if primary.Server == types.DefaultUserServer && primary.User != "" {
		return primary.User
	}
	if alt.Server == types.DefaultUserServer && alt.User != "" {
		return alt.User
	}
	if primary.Server == types.HiddenUserServer && cli != nil && cli.Store != nil && cli.Store.LIDs != nil {
		ctx, cancel := context.WithTimeout(m.ctx, 3*time.Second)
		pn, err := cli.Store.LIDs.GetPNForLID(ctx, primary.ToNonAD())
		cancel()
		if err == nil && !pn.IsEmpty() && pn.User != "" {
			return pn.User
		}
	}
	return NormalizePhoneDigits(primary.User)
}

func extractIncomingFields(msg *waE2E.Message) (IncomingMessageEvent, whatsmeow.DownloadableMessage, bool) {
	if msg == nil {
		return IncomingMessageEvent{}, nil, false
	}

	// Unwrap nested wrappers used for disappearing or caption-wrapped messages.
	for i := 0; i < 4; i++ {
		switch {
		case msg.GetEphemeralMessage().GetMessage() != nil:
			msg = msg.GetEphemeralMessage().GetMessage()
		case msg.GetViewOnceMessage().GetMessage() != nil:
			msg = msg.GetViewOnceMessage().GetMessage()
		case msg.GetViewOnceMessageV2().GetMessage() != nil:
			msg = msg.GetViewOnceMessageV2().GetMessage()
		case msg.GetDocumentWithCaptionMessage().GetMessage() != nil:
			msg = msg.GetDocumentWithCaptionMessage().GetMessage()
		default:
			goto unwrappedDone
		}
	}

unwrappedDone:
	if react := msg.GetReactionMessage(); react != nil {
		return IncomingMessageEvent{
			MessageType:      "reaction",
			ReactionEmoji:    react.GetText(),
			ReactionTargetID: react.GetKey().GetID(),
		}, nil, true
	}

	if conv := msg.GetConversation(); conv != "" {
		return IncomingMessageEvent{
			MessageType: "text",
			TextBody:    conv,
		}, nil, true
	}

	if ext := msg.GetExtendedTextMessage(); ext != nil {
		return IncomingMessageEvent{
			MessageType:      "text",
			TextBody:         ext.GetText(),
			ReplyToMessageID: ext.GetContextInfo().GetStanzaID(),
		}, nil, true
	}

	if btn := msg.GetButtonsResponseMessage(); btn != nil {
		return IncomingMessageEvent{
			MessageType:      "button_reply",
			TextBody:         btn.GetSelectedDisplayText(),
			ButtonID:         btn.GetSelectedButtonID(),
			ReplyToMessageID: btn.GetContextInfo().GetStanzaID(),
		}, nil, true
	}

	if listResp := msg.GetListResponseMessage(); listResp != nil {
		return IncomingMessageEvent{
			MessageType:      "button_reply",
			TextBody:         listResp.GetTitle(),
			ButtonID:         listResp.GetSingleSelectReply().GetSelectedRowID(),
			ReplyToMessageID: listResp.GetContextInfo().GetStanzaID(),
		}, nil, true
	}

	if img := msg.GetImageMessage(); img != nil {
		return IncomingMessageEvent{
			MessageType:      "image",
			TextBody:         img.GetCaption(),
			MimeType:         defaultString(img.GetMimetype(), "image/jpeg"),
			ReplyToMessageID: img.GetContextInfo().GetStanzaID(),
		}, img, true
	}

	if vid := msg.GetVideoMessage(); vid != nil {
		return IncomingMessageEvent{
			MessageType:      "video",
			TextBody:         vid.GetCaption(),
			MimeType:         defaultString(vid.GetMimetype(), "video/mp4"),
			ReplyToMessageID: vid.GetContextInfo().GetStanzaID(),
		}, vid, true
	}

	if aud := msg.GetAudioMessage(); aud != nil {
		return IncomingMessageEvent{
			MessageType:      "audio",
			MimeType:         defaultString(aud.GetMimetype(), "audio/ogg"),
			ReplyToMessageID: aud.GetContextInfo().GetStanzaID(),
		}, aud, true
	}

	if doc := msg.GetDocumentMessage(); doc != nil {
		return IncomingMessageEvent{
			MessageType:      "document",
			TextBody:         doc.GetCaption(),
			MimeType:         defaultString(doc.GetMimetype(), "application/octet-stream"),
			Filename:         defaultString(doc.GetFileName(), doc.GetTitle()),
			ReplyToMessageID: doc.GetContextInfo().GetStanzaID(),
		}, doc, true
	}

	if stk := msg.GetStickerMessage(); stk != nil {
		return IncomingMessageEvent{
			MessageType:      "sticker",
			MimeType:         defaultString(stk.GetMimetype(), "image/webp"),
			ReplyToMessageID: stk.GetContextInfo().GetStanzaID(),
		}, stk, true
	}

	if loc := msg.GetLocationMessage(); loc != nil {
		payload := map[string]any{
			"latitude":  loc.GetDegreesLatitude(),
			"longitude": loc.GetDegreesLongitude(),
		}
		if loc.GetName() != "" {
			payload["name"] = loc.GetName()
		}
		if loc.GetAddress() != "" {
			payload["address"] = loc.GetAddress()
		}
		encoded, _ := json.Marshal(payload)
		return IncomingMessageEvent{
			MessageType:      "location",
			TextBody:         string(encoded),
			ReplyToMessageID: loc.GetContextInfo().GetStanzaID(),
		}, nil, true
	}

	if cm := msg.GetContactMessage(); cm != nil {
		encoded := encodeContactCards([]*waE2E.ContactMessage{cm})
		return IncomingMessageEvent{
			MessageType:      "contacts",
			TextBody:         encoded,
			ReplyToMessageID: cm.GetContextInfo().GetStanzaID(),
		}, nil, true
	}

	if ca := msg.GetContactsArrayMessage(); ca != nil && len(ca.GetContacts()) > 0 {
		encoded := encodeContactCards(ca.GetContacts())
		return IncomingMessageEvent{
			MessageType:      "contacts",
			TextBody:         encoded,
			ReplyToMessageID: ca.GetContextInfo().GetStanzaID(),
		}, nil, true
	}

	return IncomingMessageEvent{}, nil, false
}

func encodeContactCards(cards []*waE2E.ContactMessage) string {
	out := make([]map[string]any, 0, len(cards))
	for _, c := range cards {
		if c == nil {
			continue
		}
		entry := map[string]any{
			"name": c.GetDisplayName(),
		}
		if phones := extractPhonesFromVCard(c.GetVcard()); len(phones) > 0 {
			entry["phones"] = phones
		}
		out = append(out, entry)
	}
	b, _ := json.Marshal(out)
	return string(b)
}

func extractPhonesFromVCard(vcard string) []string {
	var phones []string
	for _, line := range strings.Split(vcard, "\n") {
		upper := strings.ToUpper(strings.TrimSpace(line))
		if !strings.Contains(upper, "TEL") {
			continue
		}
		if idx := strings.LastIndex(line, ":"); idx != -1 && idx+1 < len(line) {
			val := strings.TrimSpace(line[idx+1:])
			if val != "" {
				phones = append(phones, val)
			}
		}
	}
	return phones
}

// SendText delivers a direct text message (with optional reply stanza ID) via WhatsApp Web.
func (m *Manager) SendText(ctx context.Context, accountID uuid.UUID, phone, text, replyToWAMID string) (string, error) {
	sess, cli, err := m.getConnectedClient(accountID)
	if err != nil {
		return "", err
	}
	to, err := NormalizeTargetJID(phone)
	if err != nil {
		return "", err
	}

	var msg *waE2E.Message
	if replyToWAMID != "" {
		msg = &waE2E.Message{
			ExtendedTextMessage: &waE2E.ExtendedTextMessage{
				Text:        proto.String(text),
				ContextInfo: &waE2E.ContextInfo{StanzaID: proto.String(replyToWAMID)},
			},
		}
	} else {
		msg = &waE2E.Message{
			Conversation: proto.String(text),
		}
	}

	return m.sendProtoMessage(ctx, sess, cli, to, msg)
}

// SendMedia encrypts, uploads, and delivers image/video/audio/voice/document bytes via WhatsApp Web.
func (m *Manager) SendMedia(ctx context.Context, accountID uuid.UUID, phone, mediaType string, data []byte, mimeType, filename, caption, replyToWAMID string) (string, error) {
	sess, cli, err := m.getConnectedClient(accountID)
	if err != nil {
		return "", err
	}
	to, err := NormalizeTargetJID(phone)
	if err != nil {
		return "", err
	}
	if len(data) == 0 {
		return "", errors.New("media payload is empty")
	}

	var ctxInfo *waE2E.ContextInfo
	if replyToWAMID != "" {
		ctxInfo = &waE2E.ContextInfo{StanzaID: proto.String(replyToWAMID)}
	}

	var waMediaType whatsmeow.MediaType
	switch strings.ToLower(mediaType) {
	case "image":
		waMediaType = whatsmeow.MediaImage
	case "video":
		waMediaType = whatsmeow.MediaVideo
	case "audio", "voice":
		waMediaType = whatsmeow.MediaAudio
	default:
		waMediaType = whatsmeow.MediaDocument
	}

	up, err := cli.Upload(ctx, data, waMediaType)
	if err != nil {
		return "", fmt.Errorf("upload media to WhatsApp: %w", err)
	}

	var msg *waE2E.Message
	switch strings.ToLower(mediaType) {
	case "image":
		msg = &waE2E.Message{
			ImageMessage: &waE2E.ImageMessage{
				Caption:       optString(caption),
				Mimetype:      proto.String(defaultString(mimeType, "image/jpeg")),
				URL:           &up.URL,
				DirectPath:    &up.DirectPath,
				MediaKey:      up.MediaKey,
				FileEncSHA256: up.FileEncSHA256,
				FileSHA256:    up.FileSHA256,
				FileLength:    &up.FileLength,
				ContextInfo:   ctxInfo,
			},
		}
	case "video":
		msg = &waE2E.Message{
			VideoMessage: &waE2E.VideoMessage{
				Caption:       optString(caption),
				Mimetype:      proto.String(defaultString(mimeType, "video/mp4")),
				URL:           &up.URL,
				DirectPath:    &up.DirectPath,
				MediaKey:      up.MediaKey,
				FileEncSHA256: up.FileEncSHA256,
				FileSHA256:    up.FileSHA256,
				FileLength:    &up.FileLength,
				ContextInfo:   ctxInfo,
			},
		}
	case "audio", "voice":
		msg = &waE2E.Message{
			AudioMessage: &waE2E.AudioMessage{
				Mimetype:      proto.String(defaultString(mimeType, "audio/ogg; codecs=opus")),
				PTT:           proto.Bool(strings.EqualFold(mediaType, "voice")),
				URL:           &up.URL,
				DirectPath:    &up.DirectPath,
				MediaKey:      up.MediaKey,
				FileEncSHA256: up.FileEncSHA256,
				FileSHA256:    up.FileSHA256,
				FileLength:    &up.FileLength,
				ContextInfo:   ctxInfo,
			},
		}
	default:
		name := defaultString(filename, "document")
		msg = &waE2E.Message{
			DocumentMessage: &waE2E.DocumentMessage{
				Caption:       optString(caption),
				Title:         proto.String(name),
				FileName:      proto.String(name),
				Mimetype:      proto.String(defaultString(mimeType, "application/octet-stream")),
				URL:           &up.URL,
				DirectPath:    &up.DirectPath,
				MediaKey:      up.MediaKey,
				FileEncSHA256: up.FileEncSHA256,
				FileSHA256:    up.FileSHA256,
				FileLength:    &up.FileLength,
				ContextInfo:   ctxInfo,
			},
		}
	}

	return m.sendProtoMessage(ctx, sess, cli, to, msg)
}

// SendReaction sends or clears an emoji reaction on an existing WhatsApp message.
func (m *Manager) SendReaction(ctx context.Context, accountID uuid.UUID, phone, targetMsgID, emoji string, isTargetFromMe bool) (string, error) {
	sess, cli, err := m.getConnectedClient(accountID)
	if err != nil {
		return "", err
	}
	to, err := NormalizeTargetJID(phone)
	if err != nil {
		return "", err
	}

	sender := to
	if isTargetFromMe {
		sender = cli.Store.GetJID().ToNonAD()
	}

	msg := cli.BuildReaction(to, sender, targetMsgID, emoji)
	return m.sendProtoMessage(ctx, sess, cli, to, msg)
}

// MarkRead sends read receipts for one or more incoming message IDs in a direct chat.
func (m *Manager) MarkRead(ctx context.Context, accountID uuid.UUID, phone string, messageIDs []string) error {
	if len(messageIDs) == 0 {
		return nil
	}
	_, cli, err := m.getConnectedClient(accountID)
	if err != nil {
		return err
	}
	to, err := NormalizeTargetJID(phone)
	if err != nil {
		return err
	}

	ids := make([]types.MessageID, len(messageIDs))
	copy(ids, messageIDs)
	return cli.MarkRead(ctx, ids, time.Now(), to, types.EmptyJID)
}

func (m *Manager) sendProtoMessage(ctx context.Context, sess *managedSession, cli *whatsmeow.Client, to types.JID, msg *waE2E.Message) (string, error) {
	msgID := cli.GenerateMessageID()
	sess.recordSentID(msgID)

	resp, err := cli.SendMessage(ctx, to, msg, whatsmeow.SendRequestExtra{ID: msgID})
	if err != nil {
		return "", err
	}
	if resp.ID != "" {
		return resp.ID, nil
	}
	return msgID, nil
}

func (m *Manager) getConnectedClient(accountID uuid.UUID) (*managedSession, *whatsmeow.Client, error) {
	if m == nil {
		return nil, nil, errors.New("WhatsApp Web manager is not initialized")
	}
	m.mu.RLock()
	sess, ok := m.sessions[accountID]
	m.mu.RUnlock()
	if !ok {
		return nil, nil, errors.New("WhatsApp Web session not found; please pair the account first")
	}

	sess.mu.Lock()
	cli := sess.client
	sess.mu.Unlock()
	if cli == nil || !cli.IsLoggedIn() {
		return nil, nil, errors.New("WhatsApp Web device is not linked; please scan QR or pair by phone")
	}
	if !cli.IsConnected() {
		if err := cli.Connect(); err != nil {
			return nil, nil, fmt.Errorf("WhatsApp Web session is disconnected: %w", err)
		}
	}
	return sess, cli, nil
}

func (s *managedSession) recordSentID(id string) {
	if id == "" {
		return
	}
	now := time.Now()
	s.recentMu.Lock()
	defer s.recentMu.Unlock()
	for k, ts := range s.recentSent {
		if now.Sub(ts) > 5*time.Minute {
			delete(s.recentSent, k)
		}
	}
	s.recentSent[id] = now
}

func (s *managedSession) wasRecentlySentByApp(id string) bool {
	if id == "" {
		return false
	}
	s.recentMu.Lock()
	defer s.recentMu.Unlock()
	ts, ok := s.recentSent[id]
	if !ok {
		return false
	}
	if time.Since(ts) > 5*time.Minute {
		delete(s.recentSent, id)
		return false
	}
	return true
}

func defaultString(val, fallback string) string {
	if val != "" {
		return val
	}
	return fallback
}
