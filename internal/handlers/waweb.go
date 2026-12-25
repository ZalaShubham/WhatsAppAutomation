package handlers

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/shridarpatil/whatomate/internal/contactutil"
	"github.com/shridarpatil/whatomate/internal/models"
	"github.com/shridarpatil/whatomate/internal/templateutil"
	"github.com/shridarpatil/whatomate/internal/waweb"
	"github.com/shridarpatil/whatomate/internal/websocket"
	"github.com/valyala/fasthttp"
	"github.com/zerodha/fastglue"
	"gorm.io/gorm"
)

// PairWhatsAppWebRequest starts a WhatsApp Web QR or phone-code linking session.
type PairWhatsAppWebRequest struct {
	AccountID         string `json:"account_id"`
	Name              string `json:"name"`
	Mode              string `json:"mode"` // "qr" or "phone"
	PhoneNumber       string `json:"phone_number"`
	IsDefaultIncoming bool   `json:"is_default_incoming"`
	IsDefaultOutgoing bool   `json:"is_default_outgoing"`
	AutoReadReceipt   bool   `json:"auto_read_receipt"`
}

// StartWAWeb wires session, incoming message, and receipt callbacks and reconnects active sessions.
func (a *App) StartWAWeb() {
	if a.WAWeb == nil {
		return
	}

	a.WAWeb.SetHandlers(
		a.handleWAWebSessionUpdate,
		a.handleWAWebIncomingMessage,
		a.handleWAWebReceipt,
	)

	var accounts []models.WhatsAppAccount
	if err := a.DB.Where("connection_type = ?", models.ConnectionTypeWhatsAppWeb).Find(&accounts).Error; err != nil {
		a.Log.Error("Failed to load WhatsApp Web accounts at startup", "error", err)
		return
	}

	bootInfos := make([]waweb.AccountBootInfo, 0, len(accounts))
	for _, acc := range accounts {
		bootInfos = append(bootInfos, waweb.AccountBootInfo{
			ID:          acc.ID,
			Name:        acc.Name,
			DeviceJID:   acc.DeviceJID,
			PhoneNumber: acc.PhoneNumber,
		})
	}
	a.WAWeb.StartAll(bootInfos)
	a.Log.Info("WhatsApp Web manager initialized", "accounts", len(bootInfos))
}

// PairWhatsAppWeb initiates QR code or phone-number pairing for a new or existing WhatsApp Web account.
func (a *App) PairWhatsAppWeb(r *fastglue.Request) error {
	orgID, userID, err := a.requireAuth(r, models.ResourceAccounts, models.ActionWrite)
	if err != nil {
		return nil
	}
	if a.WAWeb == nil {
		return r.SendErrorEnvelope(fasthttp.StatusServiceUnavailable, "WhatsApp Web integration is not initialized", nil, "")
	}

	var req PairWhatsAppWebRequest
	if err := a.decodeRequest(r, &req); err != nil {
		return nil
	}

	mode := strings.ToLower(strings.TrimSpace(req.Mode))
	if mode == "" {
		mode = waweb.PairModeQR
	}

	var account *models.WhatsAppAccount
	createdNew := false

	if req.AccountID != "" {
		parsedID, err := uuid.Parse(req.AccountID)
		if err != nil {
			return r.SendErrorEnvelope(fasthttp.StatusBadRequest, "Invalid account ID", nil, "")
		}
		account, err = findByIDAndOrg[models.WhatsAppAccount](a.DB, r, parsedID, orgID, "Account")
		if err != nil {
			return nil
		}
		if !account.IsWhatsAppWeb() {
			return r.SendErrorEnvelope(fasthttp.StatusBadRequest, "Only WhatsApp Web accounts support QR or phone pairing", nil, "")
		}
	} else {
		name := strings.TrimSpace(req.Name)
		if name == "" {
			return r.SendErrorEnvelope(fasthttp.StatusBadRequest, "Account name is required", nil, "")
		}

		// Return a clear conflict error before creating a row if the name already exists in this org.
		var count int64
		if err := a.DB.Model(&models.WhatsAppAccount{}).Where("organization_id = ? AND name = ?", orgID, name).Count(&count).Error; err == nil && count > 0 {
			return r.SendErrorEnvelope(fasthttp.StatusConflict, "An account with this name already exists", nil, "")
		}

		accountID := uuid.New()
		account = &models.WhatsAppAccount{
			BaseModel:         models.BaseModel{ID: accountID},
			OrganizationID:    orgID,
			Name:              name,
			ConnectionType:    models.ConnectionTypeWhatsAppWeb,
			PhoneID:           "waweb-pending-" + accountID.String(),
			BusinessID:        models.ConnectionTypeWhatsAppWeb,
			AccessToken:       "",
			APIVersion:        a.defaultAPIVersion(),
			IsDefaultIncoming: req.IsDefaultIncoming,
			IsDefaultOutgoing: req.IsDefaultOutgoing,
			AutoReadReceipt:   req.AutoReadReceipt,
			Status:            "pending",
			CreatedByID:       &userID,
			UpdatedByID:       &userID,
		}

		if req.IsDefaultIncoming {
			a.DB.Model(&models.WhatsAppAccount{}).
				Where("organization_id = ? AND is_default_incoming = ?", orgID, true).
				Update("is_default_incoming", false)
		}
		if req.IsDefaultOutgoing {
			a.DB.Model(&models.WhatsAppAccount{}).
				Where("organization_id = ? AND is_default_outgoing = ?", orgID, true).
				Update("is_default_outgoing", false)
		}

		if err := a.DB.Create(account).Error; err != nil {
			a.Log.Error("Failed to create pending WhatsApp Web account", "error", err)
			return r.SendErrorEnvelope(fasthttp.StatusInternalServerError, "Failed to create WhatsApp Web account", nil, "")
		}
		createdNew = true
	}

	pairCtx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	session, err := a.WAWeb.StartPairing(pairCtx, waweb.PairOptions{
		AccountID:   account.ID,
		AccountName: account.Name,
		Mode:        mode,
		PhoneNumber: req.PhoneNumber,
	})
	if err != nil {
		if createdNew {
			_ = a.DB.Unscoped().Delete(account).Error
		}
		return r.SendErrorEnvelope(fasthttp.StatusBadRequest, err.Error(), nil, "")
	}

	if createdNew {
		a.logAudit(orgID, userID, "account", account.ID, models.AuditActionCreated, nil, account)
	}

	resp := a.accountWithWAWebStatus(*account)
	return r.SendEnvelope(map[string]any{
		"account": resp,
		"session": session,
	})
}

// GetWhatsAppWebStatus returns live QR/pairing/connection state for a WhatsApp Web account.
func (a *App) GetWhatsAppWebStatus(r *fastglue.Request) error {
	orgID, _, err := a.requireAuth(r, models.ResourceAccounts, models.ActionRead)
	if err != nil {
		return nil
	}
	id, err := parsePathUUID(r, "id", "account")
	if err != nil {
		return nil
	}

	account, err := findByIDAndOrg[models.WhatsAppAccount](a.DB, r, id, orgID, "Account")
	if err != nil {
		return nil
	}
	if !account.IsWhatsAppWeb() {
		return r.SendErrorEnvelope(fasthttp.StatusBadRequest, "Account is not a WhatsApp Web account", nil, "")
	}

	var session waweb.SessionStatus
	if a.WAWeb != nil {
		session = a.WAWeb.GetStatus(account.ID)
	} else {
		session = waweb.SessionStatus{
			AccountID: account.ID,
			Status:    waweb.StatusDisconnected,
			UpdatedAt: time.Now().UTC(),
		}
	}

	if session.Status == waweb.StatusConnected && (account.Status != "active" || account.DeviceJID != session.DeviceJID) {
		a.syncConnectedWAWebAccount(account, session)
	}

	resp := accountToResponse(*account)
	resp.WAWebStatus = session.Status

	return r.SendEnvelope(map[string]any{
		"account": resp,
		"session": session,
	})
}

// ReconnectWhatsAppWeb attempts to reconnect an already paired WhatsApp Web device.
func (a *App) ReconnectWhatsAppWeb(r *fastglue.Request) error {
	orgID, _, err := a.requireAuth(r, models.ResourceAccounts, models.ActionWrite)
	if err != nil {
		return nil
	}
	if a.WAWeb == nil {
		return r.SendErrorEnvelope(fasthttp.StatusServiceUnavailable, "WhatsApp Web integration is not initialized", nil, "")
	}

	id, err := parsePathUUID(r, "id", "account")
	if err != nil {
		return nil
	}

	account, err := findByIDAndOrg[models.WhatsAppAccount](a.DB, r, id, orgID, "Account")
	if err != nil {
		return nil
	}
	if !account.IsWhatsAppWeb() {
		return r.SendErrorEnvelope(fasthttp.StatusBadRequest, "Account is not a WhatsApp Web account", nil, "")
	}

	session, err := a.WAWeb.Reconnect(account.ID, account.Name, account.DeviceJID)
	if err != nil {
		return r.SendErrorEnvelope(fasthttp.StatusBadRequest, err.Error(), nil, "")
	}

	return r.SendEnvelope(map[string]any{
		"account": a.accountWithWAWebStatus(*account),
		"session": session,
	})
}

// LogoutWhatsAppWeb unlinks a linked WhatsApp Web device and marks the account disconnected.
func (a *App) LogoutWhatsAppWeb(r *fastglue.Request) error {
	orgID, userID, err := a.requireAuth(r, models.ResourceAccounts, models.ActionWrite)
	if err != nil {
		return nil
	}

	id, err := parsePathUUID(r, "id", "account")
	if err != nil {
		return nil
	}

	account, err := findByIDAndOrg[models.WhatsAppAccount](a.DB, r, id, orgID, "Account")
	if err != nil {
		return nil
	}
	if !account.IsWhatsAppWeb() {
		return r.SendErrorEnvelope(fasthttp.StatusBadRequest, "Account is not a WhatsApp Web account", nil, "")
	}

	oldAccount := *account
	if a.WAWeb != nil {
		_ = a.WAWeb.Logout(context.Background(), account.ID, account.DeviceJID)
	}

	oldPhoneID := account.PhoneID
	updates := map[string]any{
		"device_jid":    "",
		"status":        "disconnected",
		"updated_by_id": userID,
	}
	if err := a.DB.Model(account).Updates(updates).Error; err != nil {
		a.Log.Error("Failed to update WhatsApp Web account after logout", "error", err)
		return r.SendErrorEnvelope(fasthttp.StatusInternalServerError, "Failed to update account", nil, "")
	}
	account.DeviceJID = ""
	account.Status = "disconnected"
	a.InvalidateWhatsAppAccountCache(oldPhoneID)
	a.logAudit(orgID, userID, "account", account.ID, models.AuditActionUpdated, oldAccount, account)

	return r.SendEnvelope(map[string]any{
		"account": a.accountWithWAWebStatus(*account),
		"session": a.accountSessionOrDefault(account.ID),
	})
}

func (a *App) accountSessionOrDefault(accountID uuid.UUID) waweb.SessionStatus {
	if a.WAWeb != nil {
		return a.WAWeb.GetStatus(accountID)
	}
	return waweb.SessionStatus{
		AccountID: accountID,
		Status:    waweb.StatusDisconnected,
		UpdatedAt: time.Now().UTC(),
	}
}

func (a *App) accountWithWAWebStatus(acc models.WhatsAppAccount) AccountResponse {
	resp := accountToResponse(acc)
	if acc.IsWhatsAppWeb() && a.WAWeb != nil {
		resp.WAWebStatus = a.WAWeb.GetStatus(acc.ID).Status
	}
	return resp
}

func (a *App) handleWAWebSessionUpdate(status waweb.SessionStatus) {
	var account models.WhatsAppAccount
	if err := a.DB.First(&account, "id = ?", status.AccountID).Error; err != nil {
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			a.Log.Error("Failed to load account for WhatsApp Web status update", "account_id", status.AccountID, "error", err)
		}
		return
	}

	switch status.Status {
	case waweb.StatusConnected:
		a.syncConnectedWAWebAccount(&account, status)
	case waweb.StatusLoggedOut:
		oldPhoneID := account.PhoneID
		if err := a.DB.Model(&account).Updates(map[string]any{
			"device_jid": "",
			"status":     "disconnected",
		}).Error; err != nil {
			a.Log.Error("Failed to clear logged-out WhatsApp Web device", "account_id", account.ID, "error", err)
		}
		a.InvalidateWhatsAppAccountCache(oldPhoneID)
	}

	if a.WSHub != nil {
		a.WSHub.BroadcastToOrg(account.OrganizationID, websocket.WSMessage{
			Type:    websocket.TypeWAWebSessionUpdate,
			Payload: status,
		})
	}
}

func (a *App) syncConnectedWAWebAccount(account *models.WhatsAppAccount, status waweb.SessionStatus) {
	oldPhoneID := account.PhoneID
	targetPhoneID := account.PhoneID
	if status.PhoneNumber != "" {
		candidate := "waweb:" + status.PhoneNumber
		var conflictCount int64
		a.DB.Unscoped().Model(&models.WhatsAppAccount{}).
			Where("organization_id = ? AND phone_id = ? AND id <> ?", account.OrganizationID, candidate, account.ID).
			Count(&conflictCount)
		if conflictCount == 0 {
			targetPhoneID = candidate
		} else if !strings.HasPrefix(targetPhoneID, "waweb:") || strings.HasPrefix(targetPhoneID, "waweb-pending-") {
			targetPhoneID = fmt.Sprintf("waweb:%s:%s", status.PhoneNumber, account.ID.String()[:8])
		}
	}

	updates := map[string]any{
		"status":       "active",
		"phone_id":     targetPhoneID,
		"device_jid":   status.DeviceJID,
		"phone_number": status.PhoneNumber,
	}
	if err := a.DB.Model(account).Updates(updates).Error; err != nil {
		a.Log.Error("Failed to persist connected WhatsApp Web device", "account_id", account.ID, "error", err)
		return
	}

	account.Status = "active"
	account.PhoneID = targetPhoneID
	account.DeviceJID = status.DeviceJID
	account.PhoneNumber = status.PhoneNumber

	a.InvalidateWhatsAppAccountCache(oldPhoneID)
	a.InvalidateWhatsAppAccountCache(targetPhoneID)
}

func (a *App) handleWAWebIncomingMessage(evt waweb.IncomingMessageEvent) {
	var account models.WhatsAppAccount
	if err := a.DB.First(&account, "id = ?", evt.AccountID).Error; err != nil {
		a.Log.Warn("Ignoring WhatsApp Web message for missing account", "account_id", evt.AccountID, "error", err)
		return
	}

	if evt.MessageID != "" {
		var existing models.Message
		if err := a.DB.Where("whats_app_message_id = ?", evt.MessageID).First(&existing).Error; err == nil {
			a.Log.Debug("Duplicate WhatsApp Web message detected, skipping", "message_id", evt.MessageID)
			return
		}
	}

	if evt.IsFromMe {
		a.saveWAWebOutgoingEcho(&account, evt)
		return
	}

	msg := IncomingTextMessage{
		From:      evt.ContactPhone,
		ID:        evt.MessageID,
		Timestamp: strconv.FormatInt(evt.Timestamp.Unix(), 10),
		Type:      evt.MessageType,
	}
	if evt.ReplyToMessageID != "" {
		msg.Context = &struct {
			From string `json:"from"`
			ID   string `json:"id"`
		}{ID: evt.ReplyToMessageID}
	}
	if evt.MessageType == "reaction" {
		msg.Reaction = &struct {
			MessageID string `json:"message_id"`
			Emoji     string `json:"emoji"`
		}{
			MessageID: evt.ReactionTargetID,
			Emoji:     evt.ReactionEmoji,
		}
	}

	extracted := ExtractedMessage{
		Text:     evt.TextBody,
		Type:     evt.MessageType,
		ButtonID: evt.ButtonID,
	}
	if evt.MimeType != "" || evt.Filename != "" || len(evt.MediaBytes) > 0 {
		extracted.Media = &MediaInfo{
			MediaMimeType: evt.MimeType,
			MediaFilename: evt.Filename,
		}
		if len(evt.MediaBytes) > 0 {
			if localPath, err := a.saveMediaBytesLocally(evt.MediaBytes, evt.MimeType); err != nil {
				a.Log.Error("Failed to save WhatsApp Web incoming media", "error", err, "message_id", evt.MessageID)
			} else {
				extracted.Media.MediaURL = localPath
			}
		}
	}

	a.processIncomingMessageWithAccount(&account, msg, evt.ContactName, &extracted)
}

func (a *App) saveWAWebOutgoingEcho(account *models.WhatsAppAccount, evt waweb.IncomingMessageEvent) {
	if evt.MessageType == "reaction" || evt.ContactPhone == "" {
		return
	}

	contact, _, err := contactutil.GetOrCreateContact(a.DB, account.OrganizationID, evt.ContactPhone, "")
	if err != nil {
		a.Log.Error("Failed to get or create contact for WhatsApp Web echo", "phone", evt.ContactPhone, "error", err)
		return
	}

	var mediaURL string
	if len(evt.MediaBytes) > 0 {
		if savedPath, err := a.saveMediaBytesLocally(evt.MediaBytes, evt.MimeType); err != nil {
			a.Log.Error("Failed to save WhatsApp Web echo media", "error", err, "message_id", evt.MessageID)
		} else {
			mediaURL = savedPath
		}
	}

	now := time.Now()
	message := models.Message{
		BaseModel:         models.BaseModel{ID: uuid.New()},
		OrganizationID:    account.OrganizationID,
		WhatsAppAccount:   account.Name,
		ContactID:         contact.ID,
		WhatsAppMessageID: evt.MessageID,
		Direction:         models.DirectionOutgoing,
		MessageType:       models.MessageType(evt.MessageType),
		Content:           evt.TextBody,
		MediaURL:          mediaURL,
		MediaMimeType:     evt.MimeType,
		MediaFilename:     evt.Filename,
		Status:            models.MessageStatusSent,
	}

	if evt.ReplyToMessageID != "" {
		var replyTo models.Message
		if err := a.DB.Where("whats_app_message_id = ?", evt.ReplyToMessageID).First(&replyTo).Error; err == nil {
			message.IsReply = true
			message.ReplyToMessageID = &replyTo.ID
		}
	}

	if err := a.DB.Create(&message).Error; err != nil {
		a.Log.Error("Failed to save WhatsApp Web outgoing echo", "error", err)
		return
	}

	preview := evt.TextBody
	if len(preview) > 100 {
		preview = preview[:97] + "..."
	}
	if preview == "" && evt.MessageType != "text" {
		preview = "[" + evt.MessageType + "]"
	}

	a.DB.Model(contact).Updates(map[string]any{
		"last_message_at":      now,
		"last_message_preview": preview,
		"is_read":              true,
		"whats_app_account":    account.Name,
	})

	a.broadcastNewMessage(account.OrganizationID, &message, contact)
}

func (a *App) handleWAWebReceipt(evt waweb.ReceiptEvent) {
	for _, msgID := range evt.MessageIDs {
		a.updateMessageStatus(msgID, evt.Status, nil)
	}
}

func (a *App) sendViaWhatsAppWeb(ctx context.Context, req OutgoingMessageRequest, replyToMsgID string) (string, error) {
	if a.WAWeb == nil {
		return "", errors.New("WhatsApp Web manager is not initialized")
	}
	if req.Contact == nil || req.Contact.PhoneNumber == "" {
		return "", errors.New("recipient phone number is required for WhatsApp Web")
	}

	switch req.Type {
	case models.MessageTypeText:
		return a.WAWeb.SendText(ctx, req.Account.ID, req.Contact.PhoneNumber, req.Content, replyToMsgID)

	case models.MessageTypeImage, models.MessageTypeVideo, models.MessageTypeAudio, models.MessageTypeDocument:
		data, err := a.resolveOutgoingMediaBytes(req)
		if err != nil {
			return "", err
		}
		return a.WAWeb.SendMedia(
			ctx,
			req.Account.ID,
			req.Contact.PhoneNumber,
			string(req.Type),
			data,
			req.MediaMimeType,
			req.MediaFilename,
			req.Caption,
			replyToMsgID,
		)

	case models.MessageTypeInteractive:
		text := formatInteractiveAsText(req)
		return a.WAWeb.SendText(ctx, req.Account.ID, req.Contact.PhoneNumber, text, replyToMsgID)

	case models.MessageTypeFlow:
		if req.BodyText != "" {
			return a.WAWeb.SendText(ctx, req.Account.ID, req.Contact.PhoneNumber, req.BodyText, replyToMsgID)
		}
		return "", errors.New("WhatsApp Flows require a Meta Cloud API account")

	case models.MessageTypeTemplate:
		return a.sendTemplateViaWhatsAppWeb(ctx, req, replyToMsgID)

	default:
		return "", fmt.Errorf("unsupported message type for WhatsApp Web: %s", req.Type)
	}
}

func (a *App) resolveOutgoingMediaBytes(req OutgoingMessageRequest) ([]byte, error) {
	if len(req.MediaData) > 0 {
		return req.MediaData, nil
	}
	if req.MediaURL == "" {
		return nil, errors.New("media data is required for WhatsApp Web media messages")
	}
	baseDir, err := filepath.Abs(a.getMediaStoragePath())
	if err != nil {
		return nil, fmt.Errorf("resolve media storage path: %w", err)
	}
	fullPath, err := filepath.Abs(filepath.Join(baseDir, filepath.Clean(req.MediaURL)))
	if err != nil || !strings.HasPrefix(fullPath, baseDir+string(os.PathSeparator)) {
		return nil, errors.New("invalid local media path")
	}
	data, err := os.ReadFile(fullPath)
	if err != nil {
		return nil, fmt.Errorf("read local media file: %w", err)
	}
	return data, nil
}

func formatInteractiveAsText(req OutgoingMessageRequest) string {
	var b strings.Builder
	b.WriteString(strings.TrimSpace(req.BodyText))
	if req.InteractiveType == "cta_url" && req.URL != "" {
		if b.Len() > 0 {
			b.WriteString("\n\n")
		}
		if req.ButtonText != "" {
			b.WriteString(req.ButtonText)
			b.WriteString(": ")
		}
		b.WriteString(req.URL)
		return b.String()
	}
	if len(req.Buttons) > 0 {
		if b.Len() > 0 {
			b.WriteString("\n")
		}
		for i, btn := range req.Buttons {
			b.WriteString(fmt.Sprintf("\n%d. %s", i+1, btn.Title))
		}
	}
	return b.String()
}

func (a *App) sendTemplateViaWhatsAppWeb(ctx context.Context, req OutgoingMessageRequest, replyToMsgID string) (string, error) {
	if req.Template == nil {
		return "", errors.New("template details are required")
	}

	text := templateutil.FormatAsPlainText(
		req.Template.HeaderType,
		req.Template.HeaderContent,
		req.Template.BodyContent,
		req.Template.FooterContent,
		req.HeaderParams,
		req.BodyParams,
		req.ButtonURLParams,
		req.Template.Buttons,
	)

	mediaPath := req.MediaURL
	mimeType := req.MediaMimeType
	mediaType, inferredMime := templateutil.LocalHeaderMediaMime(req.Template.HeaderType, req.Template.HeaderContent)
	if mediaPath == "" && inferredMime != "" {
		mediaPath = req.Template.HeaderContent
	}
	if mimeType == "" && inferredMime != "" {
		mimeType = inferredMime
	}
	if mediaType == "" && req.Template.HeaderType != "" {
		switch strings.ToUpper(req.Template.HeaderType) {
		case "IMAGE":
			mediaType = "image"
		case "VIDEO":
			mediaType = "video"
		case "DOCUMENT":
			mediaType = "document"
		}
	}

	if mediaPath != "" && mediaType != "" {
		mediaReq := req
		mediaReq.MediaURL = mediaPath
		data, err := a.resolveOutgoingMediaBytes(mediaReq)
		if err != nil {
			return "", err
		}
		filename := req.HeaderMediaFilename
		if filename == "" {
			filename = filepath.Base(mediaPath)
		}
		return a.WAWeb.SendMedia(
			ctx,
			req.Account.ID,
			req.Contact.PhoneNumber,
			mediaType,
			data,
			mimeType,
			filename,
			text,
			replyToMsgID,
		)
	}

	if strings.TrimSpace(text) == "" {
		return "", errors.New("template content is empty")
	}
	return a.WAWeb.SendText(ctx, req.Account.ID, req.Contact.PhoneNumber, text, replyToMsgID)
}

func (a *App) waWebAccountNameSet(orgID uuid.UUID) map[string]bool {
	names := make(map[string]bool)
	var accounts []models.WhatsAppAccount
	if err := a.DB.Select("name", "is_default_outgoing").
		Where("organization_id = ? AND connection_type = ?", orgID, models.ConnectionTypeWhatsAppWeb).
		Find(&accounts).Error; err != nil {
		return names
	}
	for _, acc := range accounts {
		names[acc.Name] = true
		if acc.IsDefaultOutgoing {
			names[""] = true
		}
	}
	return names
}
