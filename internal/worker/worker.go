package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/shridarpatil/whatomate/internal/config"
	"github.com/shridarpatil/whatomate/internal/contactutil"
	"github.com/shridarpatil/whatomate/internal/models"
	"github.com/shridarpatil/whatomate/internal/queue"
	"github.com/shridarpatil/whatomate/internal/templateutil"
	"github.com/shridarpatil/whatomate/internal/waweb"
	"github.com/shridarpatil/whatomate/pkg/whatsapp"
	"github.com/zerodha/logf"
	"gorm.io/gorm"
)

// Worker processes jobs from the queue
type Worker struct {
	Config    *config.Config
	DB        *gorm.DB
	Redis     *redis.Client
	Log       logf.Logger
	WhatsApp  *whatsapp.Client
	WAWeb     *waweb.Manager
	Consumer  *queue.RedisConsumer
	Publisher *queue.Publisher

	waWebMu       sync.Mutex
	waWebLocks    map[uuid.UUID]*sync.Mutex
	waWebLastSent map[uuid.UUID]time.Time
}

// Ensure Worker implements JobHandler interface
var _ queue.JobHandler = (*Worker)(nil)

// New creates a new Worker instance
func New(cfg *config.Config, db *gorm.DB, rdb *redis.Client, log logf.Logger) (*Worker, error) {
	consumer, err := queue.NewRedisConsumer(rdb, log)
	if err != nil {
		return nil, fmt.Errorf("failed to create consumer: %w", err)
	}

	publisher := queue.NewPublisher(rdb, log)

	return &Worker{
		Config:    cfg,
		DB:        db,
		Redis:     rdb,
		Log:       log,
		WhatsApp:  whatsapp.New(log),
		Consumer:  consumer,
		Publisher: publisher,
	}, nil
}

// Run starts the worker and processes jobs until context is cancelled
func (w *Worker) Run(ctx context.Context) error {
	w.Log.Info("Worker starting")

	err := w.Consumer.Consume(ctx, w)
	if err != nil && ctx.Err() == nil {
		return fmt.Errorf("consumer error: %w", err)
	}

	w.Log.Info("Worker stopped")
	return nil
}

// HandleRecipientJob processes a single recipient message job
func (w *Worker) HandleRecipientJob(ctx context.Context, job *queue.RecipientJob) error {
	// Check if campaign is still active before sending
	var campaign models.BulkMessageCampaign
	if err := w.DB.Where("id = ?", job.CampaignID).Preload("Template").First(&campaign).Error; err != nil {
		w.Log.Error("Failed to load campaign", "error", err, "campaign_id", job.CampaignID)
		return fmt.Errorf("failed to load campaign: %w", err)
	}

	// Skip if campaign is paused or cancelled
	if campaign.Status == models.CampaignStatusPaused || campaign.Status == models.CampaignStatusCancelled {
		w.Log.Info("Campaign not active, skipping recipient", "campaign_id", job.CampaignID, "status", campaign.Status, "recipient_id", job.RecipientID)
		return nil // Not an error, just skip
	}

	// Get WhatsApp account
	var account models.WhatsAppAccount
	if err := w.DB.Where("name = ? AND organization_id = ?", campaign.WhatsAppAccount, job.OrganizationID).First(&account).Error; err != nil {
		w.Log.Error("Failed to load WhatsApp account", "error", err, "account_name", campaign.WhatsAppAccount)
		w.updateRecipientStatus(job.RecipientID, models.MessageStatusFailed, "", "WhatsApp account not found")
		w.incrementCampaignCount(job.CampaignID, "failed_count")
		return nil // Don't retry, mark as failed
	}
	w.decryptAccountSecrets(&account)

	// Get or create contact for this recipient
	contact, _, err := contactutil.GetOrCreateContact(w.DB, job.OrganizationID, job.PhoneNumber, job.RecipientName)
	if err != nil || contact == nil {
		w.Log.Error("Failed to get or create contact", "error", err, "phone", job.PhoneNumber)
		w.updateRecipientStatus(job.RecipientID, models.MessageStatusFailed, "", "Failed to create contact")
		w.incrementCampaignCount(job.CampaignID, "failed_count")
		return nil // Don't retry
	}

	// Check marketing opt-out
	isMarketingCampaign := account.IsWhatsAppWeb() || (campaign.Template != nil && strings.EqualFold(campaign.Template.Category, "MARKETING"))
	if contact.MarketingOptOut && isMarketingCampaign {
		w.Log.Info("Skipping marketing message for opted-out contact", "contact_id", contact.ID, "phone", job.PhoneNumber)
		w.updateRecipientStatus(job.RecipientID, models.MessageStatusFailed, "", "Contact opted out of marketing messages")
		w.incrementCampaignCount(job.CampaignID, "failed_count")
		return nil
	}

	// Build recipient for sending
	recipient := &models.BulkMessageRecipient{
		PhoneNumber:    job.PhoneNumber,
		RecipientName:  job.RecipientName,
		TemplateParams: job.TemplateParams,
		HeaderParams:   job.HeaderParams,
	}

	// Create base Message record
	message := models.Message{
		OrganizationID:    job.OrganizationID,
		WhatsAppAccount:   campaign.WhatsAppAccount,
		ContactID:         contact.ID,
		Direction:         models.DirectionOutgoing,
		TemplateParams:    job.TemplateParams,
		Metadata: models.JSONB{
			"campaign_id":    job.CampaignID.String(),
			"recipient_name": job.RecipientName,
		},
	}

	var waMessageID string
	var sendErr error

	if account.IsWhatsAppWeb() {
		renderedBody := renderDirectMarketingText(campaign.CustomMessage, job.RecipientName, job.PhoneNumber, job.TemplateParams)
		if renderedBody == "" && campaign.Template != nil {
			bodyParams := jsonbToStrings(job.TemplateParams)
			if bodyParams == nil {
				bodyParams = map[string]string{}
			}
			if _, ok := bodyParams["name"]; !ok && strings.TrimSpace(job.RecipientName) != "" {
				bodyParams["name"] = strings.TrimSpace(job.RecipientName)
			}
			renderedBody = templateutil.FormatAsPlainText(
				campaign.Template.HeaderType,
				campaign.Template.HeaderContent,
				campaign.Template.BodyContent,
				campaign.Template.FooterContent,
				jsonbToStrings(job.HeaderParams),
				bodyParams,
				nil,
				campaign.Template.Buttons,
			)
		}
		var msgType models.MessageType
		waMessageID, msgType, sendErr = w.sendWhatsAppWebCampaignMessage(ctx, &account, &campaign, recipient, renderedBody)
		message.MessageType = msgType
		message.Content = renderedBody
		if campaign.HeaderMediaLocalPath != "" {
			message.MediaURL = campaign.HeaderMediaLocalPath
			message.MediaMimeType = campaign.HeaderMediaMimeType
			message.MediaFilename = campaign.HeaderMediaFilename
		} else if campaign.Template != nil {
			if _, inferredMime := templateutil.LocalHeaderMediaMime(campaign.Template.HeaderType, campaign.Template.HeaderContent); inferredMime != "" {
				message.MediaURL = campaign.Template.HeaderContent
				message.MediaMimeType = inferredMime
				message.MediaFilename = filepath.Base(campaign.Template.HeaderContent)
			}
		}
	} else {
		waMessageID, sendErr = w.sendTemplateMessage(ctx, &account, campaign.Template, recipient, campaign.HeaderMediaID, campaign.HeaderMediaFilename)
		message.MessageType = models.MessageTypeTemplate
		if campaign.Template != nil {
			message.TemplateName = campaign.Template.Name
			content := templateutil.ReplaceWithJSONBParams(campaign.Template.BodyContent, campaign.Template.BodyContent, job.TemplateParams)
			message.Content = content
			header := templateutil.HeaderText(campaign.Template.HeaderType, campaign.Template.HeaderContent,
				jsonbToStrings(job.HeaderParams), jsonbToStrings(job.TemplateParams))
			if data := templateutil.TemplateMessageData(header, campaign.Template.Buttons, nil); data != nil {
				message.InteractiveData = data
			}
			if campaign.HeaderMediaLocalPath != "" {
				message.MediaURL = campaign.HeaderMediaLocalPath
				message.MediaMimeType = campaign.HeaderMediaMimeType
				message.MediaFilename = campaign.HeaderMediaFilename
			}
		}
	}
	message.WhatsAppMessageID = waMessageID

	if sendErr != nil {
		w.Log.Error("Failed to send message", "error", sendErr, "recipient", job.PhoneNumber)
		message.Status = models.MessageStatusFailed
		message.ErrorMessage = sendErr.Error()
		w.updateRecipientStatus(job.RecipientID, models.MessageStatusFailed, "", sendErr.Error())
		w.incrementCampaignCount(job.CampaignID, "failed_count")
	} else {
		w.Log.Info("Message sent", "recipient", job.PhoneNumber, "message_id", waMessageID)
		message.Status = models.MessageStatusSent
		w.updateRecipientStatus(job.RecipientID, models.MessageStatusSent, waMessageID, "")
		w.incrementCampaignCount(job.CampaignID, "sent_count")

		// Keep contact preview/account up to date for chat visibility
		now := time.Now()
		preview := message.Content
		if len(preview) > 100 {
			preview = preview[:97] + "..."
		}
		if preview == "" && message.MessageType != models.MessageTypeText {
			preview = fmt.Sprintf("[%s]", message.MessageType)
		}
		w.DB.Model(&models.Contact{}).Where("id = ?", contact.ID).Updates(map[string]any{
			"last_message_at":      now,
			"last_message_preview": preview,
			"whats_app_account":    campaign.WhatsAppAccount,
		})
	}

	// Save message record
	if err := w.DB.Create(&message).Error; err != nil {
		w.Log.Error("Failed to save message", "error", err, "recipient", job.PhoneNumber)
	}

	// Check if campaign is complete (all recipients processed)
	w.checkCampaignCompletion(ctx, job.CampaignID, job.OrganizationID)

	return nil
}

// updateRecipientStatus updates the recipient's status in the database
func (w *Worker) updateRecipientStatus(recipientID uuid.UUID, status models.MessageStatus, waMessageID, errorMsg string) {
	updates := map[string]any{
		"status":               status,
		"whats_app_message_id": waMessageID,
	}
	if status == models.MessageStatusSent {
		updates["sent_at"] = time.Now()
	}
	if errorMsg != "" {
		updates["error_message"] = errorMsg
	}
	w.DB.Model(&models.BulkMessageRecipient{}).Where("id = ?", recipientID).Updates(updates)
}

// incrementCampaignCount increments a campaign counter atomically
func (w *Worker) incrementCampaignCount(campaignID uuid.UUID, column string) {
	w.DB.Model(&models.BulkMessageCampaign{}).
		Where("id = ?", campaignID).
		Update(column, gorm.Expr(column+" + 1"))
}

// publishCampaignStats publishes campaign stats for real-time updates
func (w *Worker) publishCampaignStats(ctx context.Context, campaignID, organizationID uuid.UUID) {
	var campaign models.BulkMessageCampaign
	if err := w.DB.Where("id = ?", campaignID).First(&campaign).Error; err != nil {
		return
	}

	_ = w.Publisher.PublishCampaignStats(ctx, &queue.CampaignStatsUpdate{
		CampaignID:     campaignID.String(),
		OrganizationID: organizationID,
		Status:         campaign.Status,
		SentCount:      campaign.SentCount,
		DeliveredCount: campaign.DeliveredCount,
		ReadCount:      campaign.ReadCount,
		FailedCount:    campaign.FailedCount,
	})
}

// checkCampaignCompletion checks if all recipients are processed and marks campaign as completed
func (w *Worker) checkCampaignCompletion(ctx context.Context, campaignID, organizationID uuid.UUID) {
	// Count pending recipients
	var pendingCount int64
	w.DB.Model(&models.BulkMessageRecipient{}).
		Where("campaign_id = ? AND status = ?", campaignID, models.MessageStatusPending).
		Count(&pendingCount)

	// If no pending recipients, mark campaign as completed
	if pendingCount == 0 {
		var campaign models.BulkMessageCampaign
		if err := w.DB.Where("id = ?", campaignID).First(&campaign).Error; err != nil {
			return
		}

		// Only complete if currently processing
		if campaign.Status != models.CampaignStatusProcessing {
			return
		}

		now := time.Now()
		w.DB.Model(&campaign).Updates(map[string]any{
			"status":       models.CampaignStatusCompleted,
			"completed_at": now,
		})

		w.Log.Info("Campaign completed", "campaign_id", campaignID, "sent", campaign.SentCount, "failed", campaign.FailedCount)

		// Publish completion status
		_ = w.Publisher.PublishCampaignStats(ctx, &queue.CampaignStatsUpdate{
			CampaignID:     campaignID.String(),
			OrganizationID: organizationID,
			Status:         models.CampaignStatusCompleted,
			SentCount:      campaign.SentCount,
			DeliveredCount: campaign.DeliveredCount,
			ReadCount:      campaign.ReadCount,
			FailedCount:    campaign.FailedCount,
		})
	} else {
		// Publish current stats
		w.publishCampaignStats(ctx, campaignID, organizationID)
	}
}

// sendTemplateMessage sends a template message via WhatsApp Cloud API
func (w *Worker) sendTemplateMessage(ctx context.Context, account *models.WhatsAppAccount, template *models.Template, recipient *models.BulkMessageRecipient, campaignHeaderMediaID, campaignHeaderMediaFilename string) (string, error) {
	waAccount := account.ToWAAccount()

	// Resolve body parameters into a map for BuildTemplateComponents
	resolvedParams := templateutil.ResolveParams(template.BodyContent, recipient.TemplateParams)
	bodyParams := make(map[string]string, len(resolvedParams))
	paramNames := templateutil.ExtParamNames(template.BodyContent)
	for i, val := range resolvedParams {
		if i < len(paramNames) {
			bodyParams[paramNames[i]] = val
		} else {
			bodyParams[fmt.Sprintf("%d", i+1)] = val
		}
	}

	// Resolve the header text parameter (if any) into its own map. Prefer
	// recipient.HeaderParams (new path, populated by AddRecipients) and fall
	// back to a TemplateParams lookup for legacy recipient rows persisted
	// before HeaderParams existed.
	var headerParams map[string]string
	if template.HeaderType == "TEXT" {
		if hNames := templateutil.ExtParamNames(template.HeaderContent); len(hNames) == 1 {
			// Skip null and empty values the same way the stored chat copy
			// does (jsonbToStrings), so both show the same header.
			name := hNames[0]
			if v := paramString(recipient.HeaderParams[name]); v != "" {
				headerParams = map[string]string{name: v}
			} else if v := paramString(recipient.TemplateParams[name]); v != "" {
				headerParams = map[string]string{name: v}
			}
		}
	}

	// Use the shared component builder (same as chat template sending).
	components, err := whatsapp.BuildTemplateComponents(
		bodyParams,
		template.HeaderType, template.HeaderContent,
		headerParams,
		campaignHeaderMediaID, campaignHeaderMediaFilename,
	)
	if err != nil {
		return "", fmt.Errorf("failed to build template components: %w", err)
	}
	// Add auto-generated button components (Flow needs flow_token)
	flowComponents := whatsapp.AutoButtonComponents(template.Buttons)
	components = append(components, flowComponents...)

	rcpt := whatsapp.Recipient{Phone: recipient.PhoneNumber}
	return w.WhatsApp.SendTemplateMessage(ctx, waAccount, rcpt, template.Name, template.Language, components)
}

// decryptAccountSecrets decrypts the encrypted secrets on a WhatsApp account.
func (w *Worker) decryptAccountSecrets(account *models.WhatsAppAccount) {
	var key string
	if w.Config != nil {
		key = w.Config.App.EncryptionKey
	}
	account.DecryptSecrets(key)
}

// Close cleans up worker resources
func (w *Worker) Close() error {
	if w.Consumer != nil {
		return w.Consumer.Close()
	}
	return nil
}

// paramString formats a JSONB param value, or returns "" for a missing or
// null one.
func paramString(v any) string {
	if v == nil {
		return ""
	}
	return fmt.Sprintf("%v", v)
}

// jsonbToStrings flattens a JSONB param map into string values.
func jsonbToStrings(params models.JSONB) map[string]string {
	if len(params) == 0 {
		return nil
	}
	out := make(map[string]string, len(params))
	for k, v := range params {
		if v != nil {
			out[k] = fmt.Sprintf("%v", v)
		}
	}
	return out
}

func (w *Worker) sendWhatsAppWebCampaignMessage(ctx context.Context, account *models.WhatsAppAccount, campaign *models.BulkMessageCampaign, recipient *models.BulkMessageRecipient, bodyText string) (string, models.MessageType, error) {
	if w.WAWeb == nil {
		return "", models.MessageTypeText, errors.New("WhatsApp Web manager is not initialized; start server with embedded workers")
	}

	if err := w.paceWhatsAppWebSend(ctx, account.ID, campaign.SendDelaySeconds); err != nil {
		return "", models.MessageTypeText, err
	}

	mediaPath := campaign.HeaderMediaLocalPath
	mimeType := campaign.HeaderMediaMimeType
	filename := campaign.HeaderMediaFilename
	if mediaPath == "" && campaign.Template != nil {
		if _, inferredMime := templateutil.LocalHeaderMediaMime(campaign.Template.HeaderType, campaign.Template.HeaderContent); inferredMime != "" {
			mediaPath = campaign.Template.HeaderContent
			mimeType = inferredMime
			filename = filepath.Base(mediaPath)
		}
	}

	if mediaPath != "" {
		mediaBytes, err := w.readCampaignMediaBytes(mediaPath)
		if err != nil {
			return "", models.MessageTypeDocument, err
		}
		msgType := messageTypeFromMime(mimeType)
		id, err := w.WAWeb.SendMedia(ctx, account.ID, recipient.PhoneNumber, string(msgType), mediaBytes, mimeType, filename, bodyText, "")
		return id, msgType, err
	}

	if strings.TrimSpace(bodyText) == "" {
		return "", models.MessageTypeText, errors.New("campaign message content is empty")
	}

	id, err := w.WAWeb.SendText(ctx, account.ID, recipient.PhoneNumber, bodyText, "")
	return id, models.MessageTypeText, err
}

// paceWhatsAppWebSend serializes bulk sends per WhatsApp Web account and enforces
// at least delaySeconds between consecutive recipients to reduce spam-flagging risk.
func (w *Worker) paceWhatsAppWebSend(ctx context.Context, accountID uuid.UUID, delaySeconds int) error {
	if delaySeconds <= 0 {
		delaySeconds = 3
	}
	if delaySeconds > 60 {
		delaySeconds = 60
	}

	w.waWebMu.Lock()
	if w.waWebLocks == nil {
		w.waWebLocks = make(map[uuid.UUID]*sync.Mutex)
	}
	if w.waWebLastSent == nil {
		w.waWebLastSent = make(map[uuid.UUID]time.Time)
	}
	acctMu, ok := w.waWebLocks[accountID]
	if !ok {
		acctMu = &sync.Mutex{}
		w.waWebLocks[accountID] = acctMu
	}
	w.waWebMu.Unlock()

	acctMu.Lock()
	defer acctMu.Unlock()

	w.waWebMu.Lock()
	last := w.waWebLastSent[accountID]
	w.waWebMu.Unlock()

	if !last.IsZero() {
		waitFor := time.Duration(delaySeconds)*time.Second - time.Since(last)
		if waitFor > 0 {
			timer := time.NewTimer(waitFor)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}

	w.waWebMu.Lock()
	w.waWebLastSent[accountID] = time.Now()
	w.waWebMu.Unlock()
	return nil
}

func (w *Worker) readCampaignMediaBytes(relPath string) ([]byte, error) {
	storagePath := "./media"
	if w.Config != nil && w.Config.Storage.LocalPath != "" {
		storagePath = w.Config.Storage.LocalPath
	}
	baseDir, err := filepath.Abs(storagePath)
	if err != nil {
		return nil, fmt.Errorf("resolve storage path: %w", err)
	}
	fullPath, err := filepath.Abs(filepath.Join(baseDir, filepath.Clean(relPath)))
	if err != nil || !strings.HasPrefix(fullPath, baseDir+string(os.PathSeparator)) {
		return nil, errors.New("invalid campaign media path")
	}
	data, err := os.ReadFile(fullPath)
	if err != nil {
		return nil, fmt.Errorf("read campaign media file: %w", err)
	}
	return data, nil
}

func messageTypeFromMime(mimeType string) models.MessageType {
	lower := strings.ToLower(mimeType)
	switch {
	case strings.HasPrefix(lower, "image/"):
		return models.MessageTypeImage
	case strings.HasPrefix(lower, "video/"):
		return models.MessageTypeVideo
	case strings.HasPrefix(lower, "audio/"):
		return models.MessageTypeAudio
	default:
		return models.MessageTypeDocument
	}
}

func renderDirectMarketingText(templateText, recipientName, phone string, params models.JSONB) string {
	out := templateText
	if out == "" {
		return ""
	}
	fallbackName := strings.TrimSpace(recipientName)
	if fallbackName == "" {
		fallbackName = "there"
	}
	out = strings.ReplaceAll(out, "{{name}}", fallbackName)
	out = strings.ReplaceAll(out, "{{recipient_name}}", fallbackName)
	out = strings.ReplaceAll(out, "{{phone}}", phone)
	out = strings.ReplaceAll(out, "{{phone_number}}", phone)
	for k, v := range params {
		if v == nil {
			continue
		}
		out = strings.ReplaceAll(out, "{{"+k+"}}", fmt.Sprintf("%v", v))
	}
	return out
}
