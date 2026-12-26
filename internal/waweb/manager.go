package waweb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/google/uuid"
	"github.com/zerodha/logf"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// Session status constants returned to callers and pushed over WebSocket.
const (
	StatusDisconnected     = "disconnected"
	StatusConnecting       = "connecting"
	StatusQRReady          = "qr_ready"
	StatusPairingCodeReady = "pairing_code_ready"
	StatusConnected        = "connected"
	StatusLoggedOut        = "logged_out"
	StatusError            = "error"
)

// SessionStatus describes the live WhatsApp Web linking or connection state for an account.
type SessionStatus struct {
	AccountID   uuid.UUID  `json:"account_id"`
	AccountName string     `json:"account_name,omitempty"`
	Status      string     `json:"status"`
	QRCode      string     `json:"qr_code,omitempty"`
	QRDataURL   string     `json:"qr_data_url,omitempty"`
	PairingCode string     `json:"pairing_code,omitempty"`
	DeviceJID   string     `json:"device_jid,omitempty"`
	PhoneNumber string     `json:"phone_number,omitempty"`
	PushName    string     `json:"push_name,omitempty"`
	Error       string     `json:"error,omitempty"`
	ExpiresAt   *time.Time `json:"expires_at,omitempty"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

// AccountBootInfo carries the fields needed to restore existing WhatsApp Web sessions at startup.
type AccountBootInfo struct {
	ID          uuid.UUID
	Name        string
	DeviceJID   string
	PhoneNumber string
}

// IncomingMessageEvent represents a normalized WhatsApp Web message or reaction delivered to handlers.
type IncomingMessageEvent struct {
	AccountID        uuid.UUID
	MessageID        string
	ContactPhone     string
	ContactName      string
	IsFromMe         bool
	Timestamp        time.Time
	MessageType      string
	TextBody         string
	ButtonID         string
	MimeType         string
	Filename         string
	MediaBytes       []byte
	ReplyToMessageID string
	ReactionEmoji    string
	ReactionTargetID string
}

// ReceiptEvent represents a delivery or read receipt from WhatsApp Web.
type ReceiptEvent struct {
	AccountID  uuid.UUID
	MessageIDs []string
	Status     string
	Timestamp  time.Time
}

// SessionEventHandler is invoked whenever a WhatsApp Web session changes state.
type SessionEventHandler func(SessionStatus)

// IncomingMessageHandler is invoked for each inbound or echoed direct message.
type IncomingMessageHandler func(IncomingMessageEvent)

// ReceiptHandler is invoked for delivery/read status updates on outgoing messages.
type ReceiptHandler func(ReceiptEvent)

type waLoggerAdapter struct {
	log    logf.Logger
	module string
}

func (l *waLoggerAdapter) Errorf(msg string, args ...any) {
	l.log.Error(fmt.Sprintf(msg, args...), "wa_module", l.module)
}

func (l *waLoggerAdapter) Warnf(msg string, args ...any) {
	l.log.Warn(fmt.Sprintf(msg, args...), "wa_module", l.module)
}

func (l *waLoggerAdapter) Infof(msg string, args ...any) {
	l.log.Info(fmt.Sprintf(msg, args...), "wa_module", l.module)
}

func (l *waLoggerAdapter) Debugf(_ string, _ ...any) {
	// Deliberately suppressed to keep noisy binary handshake logs out of app logs.
}

func (l *waLoggerAdapter) Sub(module string) waLog.Logger {
	name := module
	if l.module != "" && module != "" {
		name = l.module + "/" + module
	} else if l.module != "" {
		name = l.module
	}
	return &waLoggerAdapter{log: l.log, module: name}
}

type managedSession struct {
	mu          sync.Mutex
	accountID   uuid.UUID
	accountName string
	client      *whatsmeow.Client
	handlerID   uint32
	pairCancel  context.CancelFunc
	status      SessionStatus

	recentMu   sync.Mutex
	recentSent map[string]time.Time
}

func newManagedSession(accountID uuid.UUID, accountName string) *managedSession {
	return &managedSession{
		accountID:   accountID,
		accountName: accountName,
		status: SessionStatus{
			AccountID:   accountID,
			AccountName: accountName,
			Status:      StatusDisconnected,
			UpdatedAt:   time.Now().UTC(),
		},
		recentSent: make(map[string]time.Time),
	}
}

func (s *managedSession) snapshot() SessionStatus {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := s.status
	if s.status.ExpiresAt != nil {
		t := *s.status.ExpiresAt
		cp.ExpiresAt = &t
	}
	return cp
}

// Manager owns WhatsApp Web (whatsmeow) device sessions backed by PostgreSQL sqlstore.
type Manager struct {
	ctx       context.Context
	cancel    context.CancelFunc
	container *sqlstore.Container
	log       logf.Logger
	waLog     waLog.Logger

	mu       sync.RWMutex
	sessions map[uuid.UUID]*managedSession

	cbMu              sync.RWMutex
	onSessionUpdate   SessionEventHandler
	onIncomingMessage IncomingMessageHandler
	onReceipt         ReceiptHandler
}

// NewManager initializes the whatsmeow PostgreSQL store container using an existing SQL DB pool.
func NewManager(parentCtx context.Context, sqlDB *sql.DB, log logf.Logger) (*Manager, error) {
	if sqlDB == nil {
		return nil, errors.New("sql database handle is required")
	}
	ctx, cancel := context.WithCancel(parentCtx)
	waLogger := &waLoggerAdapter{log: log, module: "waweb"}

	container := sqlstore.NewWithDB(sqlDB, "postgres", waLogger.Sub("sqlstore"))
	if err := container.Upgrade(ctx); err != nil {
		cancel()
		return nil, fmt.Errorf("upgrade whatsmeow tables: %w", err)
	}

	return &Manager{
		ctx:       ctx,
		cancel:    cancel,
		container: container,
		log:       log,
		waLog:     waLogger,
		sessions:  make(map[uuid.UUID]*managedSession),
	}, nil
}

// SetHandlers registers callbacks invoked on session transitions, inbound messages, and receipts.
func (m *Manager) SetHandlers(onSession SessionEventHandler, onMessage IncomingMessageHandler, onReceipt ReceiptHandler) {
	m.cbMu.Lock()
	defer m.cbMu.Unlock()
	m.onSessionUpdate = onSession
	m.onIncomingMessage = onMessage
	m.onReceipt = onReceipt
}

// StartAll restores and reconnects all previously linked WhatsApp Web accounts asynchronously.
func (m *Manager) StartAll(accounts []AccountBootInfo) {
	for _, acc := range accounts {
		if acc.DeviceJID == "" {
			sess := m.getOrCreateSession(acc.ID, acc.Name)
			sess.mu.Lock()
			sess.status.PhoneNumber = acc.PhoneNumber
			sess.status.Status = StatusDisconnected
			sess.status.UpdatedAt = time.Now().UTC()
			sess.mu.Unlock()
			continue
		}
		account := acc
		go func() {
			if _, err := m.Reconnect(account.ID, account.Name, account.DeviceJID); err != nil {
				m.log.Warn("Failed to restore WhatsApp Web session", "account_id", account.ID, "name", account.Name, "error", err)
			}
		}()
	}
}

// GetStatus returns the live session status for a WhatsApp Web account.
func (m *Manager) GetStatus(accountID uuid.UUID) SessionStatus {
	m.mu.RLock()
	sess, ok := m.sessions[accountID]
	m.mu.RUnlock()
	if !ok {
		return SessionStatus{
			AccountID: accountID,
			Status:    StatusDisconnected,
			UpdatedAt: time.Now().UTC(),
		}
	}

	snap := sess.snapshot()
	sess.mu.Lock()
	cli := sess.client
	sess.mu.Unlock()
	if cli != nil && cli.IsConnected() && cli.IsLoggedIn() && snap.Status != StatusConnected {
		snap.Status = StatusConnected
	}
	return snap
}

// Reconnect loads the persisted device for accountID and connects its WhatsApp Web client.
func (m *Manager) Reconnect(accountID uuid.UUID, accountName, deviceJID string) (*SessionStatus, error) {
	if m.container == nil {
		return nil, errors.New("WhatsApp Web manager is not initialized")
	}
	if deviceJID == "" {
		return nil, errors.New("no linked WhatsApp device found; please pair with QR code or phone number")
	}

	parsedJID, err := types.ParseJID(deviceJID)
	if err != nil {
		return nil, fmt.Errorf("invalid stored device JID: %w", err)
	}

	sess := m.getOrCreateSession(accountID, accountName)
	sess.mu.Lock()
	if sess.client != nil {
		if sess.client.IsConnected() && sess.client.IsLoggedIn() {
			snap := sess.status
			snap.Status = StatusConnected
			sess.mu.Unlock()
			return &snap, nil
		}
		if sess.client.Store != nil && sess.client.Store.ID != nil {
			cli := sess.client
			sess.status.Status = StatusConnecting
			sess.status.Error = ""
			sess.status.UpdatedAt = time.Now().UTC()
			sess.mu.Unlock()
			if err := cli.Connect(); err != nil {
				m.updateStatusError(sess, err)
				return nil, fmt.Errorf("reconnect WhatsApp Web session: %w", err)
			}
			snap := sess.snapshot()
			return &snap, nil
		}
		cli, handlerID := m.takeClientLocked(sess)
		sess.mu.Unlock()
		disconnectClient(cli, handlerID)
	} else {
		sess.mu.Unlock()
	}

	device, err := m.container.GetDevice(m.ctx, parsedJID)
	if err != nil {
		return nil, fmt.Errorf("load stored device: %w", err)
	}
	if device == nil {
		m.setDisconnectedStatus(sess, StatusLoggedOut, "WhatsApp Web device session is no longer registered; please pair again")
		return nil, errors.New("stored WhatsApp Web device not found; please pair again")
	}

	cli := whatsmeow.NewClient(device, m.waLog.Sub(accountName))
	cli.EnableAutoReconnect = true
	cli.InitialAutoReconnect = true
	cli.AutoTrustIdentity = true

	handlerID := cli.AddEventHandler(func(evt any) {
		m.handleClientEvent(sess, cli, evt)
	})

	sess.mu.Lock()
	sess.accountName = accountName
	sess.client = cli
	sess.handlerID = handlerID
	sess.status.AccountName = accountName
	sess.status.Status = StatusConnecting
	sess.status.DeviceJID = device.GetJID().String()
	sess.status.PhoneNumber = device.GetJID().User
	sess.status.PushName = device.PushName
	sess.status.Error = ""
	sess.status.UpdatedAt = time.Now().UTC()
	sess.mu.Unlock()

	m.emitSessionStatus(sess.snapshot())

	if err := cli.Connect(); err != nil {
		m.updateStatusError(sess, err)
		return nil, fmt.Errorf("connect WhatsApp Web session: %w", err)
	}

	snap := sess.snapshot()
	return &snap, nil
}

// Logout unlinks the WhatsApp Web device, removes persisted credentials, and closes the socket.
func (m *Manager) Logout(ctx context.Context, accountID uuid.UUID, deviceJID string) error {
	m.mu.RLock()
	sess := m.sessions[accountID]
	m.mu.RUnlock()

	if sess != nil {
		sess.mu.Lock()
		if sess.pairCancel != nil {
			sess.pairCancel()
			sess.pairCancel = nil
		}
		cli, handlerID := m.takeClientLocked(sess)
		sess.mu.Unlock()

		if cli != nil {
			if handlerID != 0 {
				cli.RemoveEventHandler(handlerID)
			}
			if cli.IsLoggedIn() {
				logoutCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
				err := cli.Logout(logoutCtx)
				cancel()
				if err != nil {
					m.log.Warn("WhatsApp remote logout failed; deleting local device store", "account_id", accountID, "error", err)
					cli.Disconnect()
					if cli.Store != nil && cli.Store.ID != nil {
						_ = cli.Store.Delete(ctx)
					}
				}
			} else {
				cli.Disconnect()
				if cli.Store != nil && cli.Store.ID != nil {
					_ = cli.Store.Delete(ctx)
				}
			}
		}
		m.setDisconnectedStatus(sess, StatusLoggedOut, "")
	} else if deviceJID != "" && m.container != nil {
		if jid, err := types.ParseJID(deviceJID); err == nil {
			if dev, err := m.container.GetDevice(ctx, jid); err == nil && dev != nil {
				_ = m.container.DeleteDevice(ctx, dev)
			}
		}
	}

	return nil
}

// RemoveSession disconnects and forgets an account's in-memory session (used on account deletion).
func (m *Manager) RemoveSession(ctx context.Context, accountID uuid.UUID, deviceJID string) {
	_ = m.Logout(ctx, accountID, deviceJID)
	m.mu.Lock()
	delete(m.sessions, accountID)
	m.mu.Unlock()
}

// Close disconnects all active WhatsApp Web clients cleanly on server shutdown.
func (m *Manager) Close() {
	m.cancel()
	m.mu.Lock()
	sessions := make([]*managedSession, 0, len(m.sessions))
	for _, s := range m.sessions {
		sessions = append(sessions, s)
	}
	m.mu.Unlock()

	for _, s := range sessions {
		s.mu.Lock()
		if s.pairCancel != nil {
			s.pairCancel()
			s.pairCancel = nil
		}
		cli, handlerID := m.takeClientLocked(s)
		s.mu.Unlock()
		disconnectClient(cli, handlerID)
	}
}

func (m *Manager) getOrCreateSession(accountID uuid.UUID, accountName string) *managedSession {
	m.mu.Lock()
	defer m.mu.Unlock()
	if sess, ok := m.sessions[accountID]; ok {
		if accountName != "" {
			sess.mu.Lock()
			sess.accountName = accountName
			sess.status.AccountName = accountName
			sess.mu.Unlock()
		}
		return sess
	}
	sess := newManagedSession(accountID, accountName)
	m.sessions[accountID] = sess
	return sess
}

func (m *Manager) takeClientLocked(sess *managedSession) (*whatsmeow.Client, uint32) {
	cli := sess.client
	handlerID := sess.handlerID
	sess.client = nil
	sess.handlerID = 0
	return cli, handlerID
}

func disconnectClient(cli *whatsmeow.Client, handlerID uint32) {
	if cli == nil {
		return
	}
	if handlerID != 0 {
		cli.RemoveEventHandler(handlerID)
	}
	cli.Disconnect()
}

func (m *Manager) setDisconnectedStatus(sess *managedSession, status, errMsg string) {
	sess.mu.Lock()
	sess.status.Status = status
	sess.status.QRCode = ""
	sess.status.QRDataURL = ""
	sess.status.PairingCode = ""
	sess.status.ExpiresAt = nil
	if status == StatusLoggedOut {
		sess.status.DeviceJID = ""
		sess.status.PhoneNumber = ""
		sess.status.PushName = ""
	}
	sess.status.Error = errMsg
	sess.status.UpdatedAt = time.Now().UTC()
	snap := sess.status
	sess.mu.Unlock()
	m.emitSessionStatus(snap)
}

func (m *Manager) updateStatusError(sess *managedSession, err error) {
	if err == nil {
		return
	}
	sess.mu.Lock()
	sess.status.Status = StatusError
	sess.status.Error = err.Error()
	sess.status.UpdatedAt = time.Now().UTC()
	snap := sess.status
	sess.mu.Unlock()
	m.emitSessionStatus(snap)
}

func (m *Manager) emitSessionStatus(status SessionStatus) {
	m.cbMu.RLock()
	cb := m.onSessionUpdate
	m.cbMu.RUnlock()
	if cb != nil {
		cb(status)
	}
}

func (m *Manager) emitIncomingMessage(evt IncomingMessageEvent) {
	m.cbMu.RLock()
	cb := m.onIncomingMessage
	m.cbMu.RUnlock()
	if cb != nil {
		cb(evt)
	}
}

func (m *Manager) emitReceipt(evt ReceiptEvent) {
	m.cbMu.RLock()
	cb := m.onReceipt
	m.cbMu.RUnlock()
	if cb != nil {
		cb(evt)
	}
}

// NormalizePhoneDigits strips all non-digit characters from a phone number string.
func NormalizePhoneDigits(raw string) string {
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		if unicode.IsDigit(r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// NormalizeTargetJID parses either an explicit WhatsApp JID or a phone number into a user JID.
func NormalizeTargetJID(phoneOrJID string) (types.JID, error) {
	trimmed := strings.TrimSpace(phoneOrJID)
	if trimmed == "" {
		return types.EmptyJID, errors.New("recipient phone number is empty")
	}
	if strings.Contains(trimmed, "@") {
		jid, err := types.ParseJID(trimmed)
		if err != nil {
			return types.EmptyJID, fmt.Errorf("invalid JID %q: %w", trimmed, err)
		}
		return jid.ToNonAD(), nil
	}
	digits := NormalizePhoneDigits(trimmed)
	if len(digits) < 7 || len(digits) > 15 {
		return types.EmptyJID, fmt.Errorf("invalid phone number %q", phoneOrJID)
	}
	return types.NewJID(digits, types.DefaultUserServer), nil
}

func optString(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func isIgnoredChat(chat types.JID, isGroup bool) bool {
	if isGroup || chat.IsEmpty() || chat == types.StatusBroadcastJID {
		return true
	}
	return slices.Contains([]string{
		types.GroupServer,
		types.BroadcastServer,
		types.NewsletterServer,
		types.BotServer,
	}, chat.Server)
}
