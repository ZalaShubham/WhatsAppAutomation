package waweb

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/skip2/go-qrcode"
	"go.mau.fi/whatsmeow"
)

// Supported WhatsApp Web pairing modes.
const (
	PairModeQR    = "qr"
	PairModePhone = "phone"
)

// PairOptions configures a new WhatsApp Web device linking attempt.
type PairOptions struct {
	AccountID   uuid.UUID
	AccountName string
	Mode        string
	PhoneNumber string
}

// StartPairing starts either a QR-code or phone-number pairing session for a WhatsApp Web account
// and waits until the initial QR image or 8-character pairing code is ready for the UI.
func (m *Manager) StartPairing(ctx context.Context, opts PairOptions) (*SessionStatus, error) {
	if opts.AccountID == uuid.Nil {
		return nil, errors.New("account ID is required")
	}
	mode := opts.Mode
	if mode == "" {
		mode = PairModeQR
	}
	if mode != PairModeQR && mode != PairModePhone {
		return nil, fmt.Errorf("unsupported pairing mode %q (expected qr or phone)", mode)
	}

	var phoneDigits string
	if mode == PairModePhone {
		phoneDigits = NormalizePhoneDigits(opts.PhoneNumber)
		if len(phoneDigits) < 7 || len(phoneDigits) > 15 {
			return nil, errors.New("valid international phone number with country code is required (7-15 digits)")
		}
	}

	if m == nil || m.container == nil {
		return nil, errors.New("WhatsApp Web manager is not initialized")
	}

	sess := m.getOrCreateSession(opts.AccountID, opts.AccountName)
	sess.mu.Lock()
	if sess.client != nil && sess.client.IsLoggedIn() {
		sess.mu.Unlock()
		return nil, errors.New("WhatsApp account is already linked; logout first to link a different device")
	}
	if sess.pairCancel != nil {
		sess.pairCancel()
		sess.pairCancel = nil
	}
	prevCli, prevHandlerID := m.takeClientLocked(sess)

	device := m.container.NewDevice()
	cli := whatsmeow.NewClient(device, m.waLog.Sub(opts.AccountName))
	cli.EnableAutoReconnect = true
	cli.InitialAutoReconnect = true
	cli.AutoTrustIdentity = true

	pairCtx, pairCancel := context.WithCancel(m.ctx)
	sess.accountName = opts.AccountName
	sess.client = cli
	sess.pairCancel = pairCancel
	sess.handlerID = cli.AddEventHandler(func(evt any) {
		m.handleClientEvent(sess, cli, evt)
	})
	sess.status = SessionStatus{
		AccountID:   opts.AccountID,
		AccountName: opts.AccountName,
		Status:      StatusConnecting,
		PhoneNumber: phoneDigits,
		UpdatedAt:   time.Now().UTC(),
	}
	sess.mu.Unlock()
	disconnectClient(prevCli, prevHandlerID)

	cleanupFailure := func() {
		pairCancel()
		sess.mu.Lock()
		var oldCli *whatsmeow.Client
		var oldHandlerID uint32
		if sess.client == cli {
			sess.pairCancel = nil
			oldCli, oldHandlerID = m.takeClientLocked(sess)
		} else {
			oldCli = cli
		}
		sess.mu.Unlock()
		disconnectClient(oldCli, oldHandlerID)
	}

	qrChan, err := cli.GetQRChannel(pairCtx)
	if err != nil {
		cleanupFailure()
		return nil, fmt.Errorf("initialize WhatsApp Web QR channel: %w", err)
	}

	if err := cli.Connect(); err != nil {
		cleanupFailure()
		m.updateStatusError(sess, err)
		return nil, fmt.Errorf("connect to WhatsApp Web servers: %w", err)
	}

	waitTimer := time.NewTimer(20 * time.Second)
	defer waitTimer.Stop()

	for {
		select {
		case <-ctx.Done():
			cleanupFailure()
			return nil, ctx.Err()
		case <-pairCtx.Done():
			return nil, errors.New("pairing session was cancelled")
		case <-waitTimer.C:
			cleanupFailure()
			err := errors.New("timed out waiting for WhatsApp Web pairing handshake")
			m.updateStatusError(sess, err)
			return nil, err
		case item, ok := <-qrChan:
			if !ok {
				cleanupFailure()
				err := errors.New("WhatsApp Web pairing channel closed unexpectedly")
				m.updateStatusError(sess, err)
				return nil, err
			}

			switch item.Event {
			case whatsmeow.QRChannelEventCode:
				if mode == PairModePhone {
					code, err := cli.PairPhone(pairCtx, phoneDigits, true, whatsmeow.PairClientChrome, "Chrome (Windows)")
					if err != nil {
						cleanupFailure()
						m.updateStatusError(sess, err)
						return nil, fmt.Errorf("generate phone pairing code: %w", err)
					}
					expiresAt := time.Now().UTC().Add(150 * time.Second)
					sess.mu.Lock()
					sess.status.Status = StatusPairingCodeReady
					sess.status.PairingCode = code
					sess.status.PhoneNumber = phoneDigits
					sess.status.QRCode = ""
					sess.status.QRDataURL = ""
					sess.status.Error = ""
					sess.status.ExpiresAt = &expiresAt
					sess.status.UpdatedAt = time.Now().UTC()
					snap := sess.status
					sess.mu.Unlock()

					m.emitSessionStatus(snap)
					go m.consumeQRChannel(pairCtx, sess, cli, qrChan, mode)
					return &snap, nil
				}

				dataURL, err := encodeQRDataURL(item.Code)
				if err != nil {
					cleanupFailure()
					m.updateStatusError(sess, err)
					return nil, fmt.Errorf("render QR code image: %w", err)
				}
				ttl := item.Timeout
				if ttl <= 0 {
					ttl = 60 * time.Second
				}
				expiresAt := time.Now().UTC().Add(ttl)

				sess.mu.Lock()
				sess.status.Status = StatusQRReady
				sess.status.QRCode = item.Code
				sess.status.QRDataURL = dataURL
				sess.status.PairingCode = ""
				sess.status.Error = ""
				sess.status.ExpiresAt = &expiresAt
				sess.status.UpdatedAt = time.Now().UTC()
				snap := sess.status
				sess.mu.Unlock()

				m.emitSessionStatus(snap)
				go m.consumeQRChannel(pairCtx, sess, cli, qrChan, mode)
				return &snap, nil

			case whatsmeow.QRChannelSuccess.Event:
				snap := sess.snapshot()
				return &snap, nil

			default:
				cleanupFailure()
				err := qrItemToError(item)
				m.updateStatusError(sess, err)
				return nil, err
			}
		}
	}
}

func (m *Manager) consumeQRChannel(pairCtx context.Context, sess *managedSession, cli *whatsmeow.Client, qrChan <-chan whatsmeow.QRChannelItem, mode string) {
	for {
		select {
		case <-pairCtx.Done():
			return
		case item, ok := <-qrChan:
			if !ok {
				return
			}
			switch item.Event {
			case whatsmeow.QRChannelEventCode:
				if mode != PairModeQR {
					// WhatsApp rotates QR frames during phone-code pairing; keep showing the 8-char code.
					continue
				}
				dataURL, err := encodeQRDataURL(item.Code)
				if err != nil {
					m.log.Warn("Failed to encode refreshed QR code", "account_id", sess.accountID, "error", err)
					continue
				}
				ttl := item.Timeout
				if ttl <= 0 {
					ttl = 20 * time.Second
				}
				expiresAt := time.Now().UTC().Add(ttl)

				sess.mu.Lock()
				// Ignore refreshed QR codes once connected.
				if sess.client != cli || sess.status.Status == StatusConnected {
					sess.mu.Unlock()
					continue
				}
				sess.status.Status = StatusQRReady
				sess.status.QRCode = item.Code
				sess.status.QRDataURL = dataURL
				sess.status.ExpiresAt = &expiresAt
				sess.status.Error = ""
				sess.status.UpdatedAt = time.Now().UTC()
				snap := sess.status
				sess.mu.Unlock()

				m.emitSessionStatus(snap)

			case whatsmeow.QRChannelSuccess.Event:
				// Leave client running; PairSuccess / Connected events transition status to connected.
				return

			default:
				err := qrItemToError(item)
				sess.mu.Lock()
				var oldCli *whatsmeow.Client
				var oldHandlerID uint32
				isCurrentUnpaired := sess.client == cli && !cli.IsLoggedIn()
				if isCurrentUnpaired {
					sess.pairCancel = nil
					oldCli, oldHandlerID = m.takeClientLocked(sess)
					sess.status.Status = StatusError
					sess.status.QRCode = ""
					sess.status.QRDataURL = ""
					sess.status.PairingCode = ""
					sess.status.ExpiresAt = nil
					sess.status.Error = err.Error()
					sess.status.UpdatedAt = time.Now().UTC()
				}
				snap := sess.status
				sess.mu.Unlock()
				if isCurrentUnpaired {
					disconnectClient(oldCli, oldHandlerID)
					m.emitSessionStatus(snap)
				}
				return
			}
		}
	}
}

func qrItemToError(item whatsmeow.QRChannelItem) error {
	if item.Error != nil {
		return item.Error
	}
	switch item.Event {
	case whatsmeow.QRChannelTimeout.Event:
		return errors.New("pairing timed out before confirmation; please generate a new code")
	case whatsmeow.QRChannelClientOutdated.Event:
		return errors.New("WhatsApp Web protocol client is outdated")
	case whatsmeow.QRChannelScannedWithoutMultidevice.Event:
		return errors.New("multi-device beta/linked devices must be enabled on WhatsApp")
	case whatsmeow.QRChannelErrUnexpectedEvent.Event:
		return errors.New("unexpected WhatsApp Web pairing state; please try again")
	default:
		return fmt.Errorf("WhatsApp Web pairing failed (%s)", item.Event)
	}
}

func encodeQRDataURL(content string) (string, error) {
	if content == "" {
		return "", errors.New("empty QR content")
	}
	pngBytes, err := qrcode.Encode(content, qrcode.Medium, 256)
	if err != nil {
		return "", err
	}
	return "data:image/png;base64," + base64.StdEncoding.EncodeToString(pngBytes), nil
}
