package recall

import (
	"context"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"

	"recall-audio-processing/internal/config"
	"recall-audio-processing/internal/dto"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/websocket/v2"
)

type Service interface {
	CreateBot(ctx context.Context, req dto.CreateBotRequest) (*dto.CreateBotResponse, error)
	ProcessRealtimeMessage(messageType int, payload []byte, fallbackBotID string) (*dto.RealtimeProcessResult, error)
	HandleLifecycleEvent(event dto.LifecycleWebhook) error
	// ClearSessionState releases per-session participant tracking state.
	ClearSessionState(sessionID string)
}

type Handler struct {
	svc            Service
	webhookAuthKey string
	audioDir       string
}

func NewHandler(svc Service, cfg config.RecallConfig) *Handler {
	return &Handler{
		svc:            svc,
		webhookAuthKey: cfg.WebhookAuthKey,
		audioDir:       cfg.AudioDir,
	}
}

// respondError writes a JSON error envelope and sets the given HTTP status.
// Pass a non-nil err to include its message in the "details" field.
func respondError(c *fiber.Ctx, status int, msg string, err error) error {
	resp := dto.ErrorResponse{Code: status, Error: msg}
	if err != nil {
		resp.Details = err.Error()
	}
	return c.Status(status).JSON(resp)
}

func (h *Handler) CreateBot(c *fiber.Ctx) error {
	var req dto.CreateBotRequest
	if err := c.BodyParser(&req); err != nil {
		return respondError(c, http.StatusBadRequest, "invalid JSON body", err)
	}

	if strings.TrimSpace(req.MeetingURL) == "" {
		return respondError(c, http.StatusBadRequest, "meeting_url is required", nil)
	}

	resp, err := h.svc.CreateBot(c.UserContext(), req)
	if err != nil {
		slog.Error("creating Recall bot", "error", err)
		return respondError(c, http.StatusBadGateway, "failed to create Recall bot", err)
	}

	return c.Status(http.StatusCreated).JSON(resp)
}

func (h *Handler) LifecycleWebhook(c *fiber.Ctx) error {
	if h.webhookAuthKey != "" && c.Get("X-Recall-Webhook-Secret") != h.webhookAuthKey {
		return respondError(c, http.StatusUnauthorized, "invalid webhook secret", nil)
	}

	var payload dto.LifecycleWebhook
	if err := c.BodyParser(&payload); err != nil {
		return respondError(c, http.StatusBadRequest, "invalid lifecycle webhook payload", err)
	}

	if strings.TrimSpace(payload.Event) == "" {
		return respondError(c, http.StatusBadRequest, "event is required", nil)
	}

	if err := h.svc.HandleLifecycleEvent(payload); err != nil {
		slog.Error("handling lifecycle event", "event", payload.Event, "error", err)
		return respondError(c, http.StatusInternalServerError, "failed to process lifecycle event", err)
	}

	return c.Status(http.StatusAccepted).JSON(fiber.Map{
		"received": true,
		"event":    payload.Event,
	})
}

func (h *Handler) WebSocketAuthMiddleware(c *fiber.Ctx) error {
	if h.webhookAuthKey == "" {
		return c.Next()
	}

	if c.Query("token") != h.webhookAuthKey {
		return respondError(c, http.StatusUnauthorized, "invalid websocket ingest token", nil)
	}

	return c.Next()
}

func (h *Handler) HandleRealtimeWebSocket(conn *websocket.Conn) {
	defer conn.Close()

	// Prefer an explicit session_id query param; fall back to bot_id.
	// This is used as the NATS session token and WAV file name prefix.
	sessionID := strings.TrimSpace(conn.Query("session_id"))
	if sessionID == "" {
		sessionID = strings.TrimSpace(conn.Query("bot_id"))
	}
	if sessionID == "" {
		sessionID = "unknown-session"
	}

	fallbackBotID := sessionID
	audioDir := h.audioDir
	if audioDir == "" {
		audioDir = "recordings"
	}

	baseName := sanitizeAudioSourceForFile(sessionID)
	if baseName == "" {
		baseName = "audio"
	}

	writers := map[string]*wavWriter{}
	defer func() {
		h.svc.ClearSessionState(sessionID)
		for sourceID, ww := range writers {
			if ww == nil {
				continue
			}
			if err := ww.finalize(); err != nil {
				slog.Error("failed to finalize wav file", "audio_source_id", sourceID, "error", err)
			} else {
				slog.Info("wav recording finalized", "audio_source_id", sourceID)
			}
		}
	}()

	for {
		messageType, payload, err := conn.ReadMessage()
		if err != nil {
			slog.Info("realtime websocket closed", "error", err)
			return
		}

		result, err := h.svc.ProcessRealtimeMessage(messageType, payload, fallbackBotID)
		if err != nil {
			slog.Warn("failed to process realtime message", "error", err)
			continue
		}
		if result == nil {
			continue
		}

		if len(result.AudioChunk) > 0 {
			sourceID := normalizeAudioSourceID(result.AudioSourceID)
			ww := writers[sourceID]
			if ww == nil {
				// Name: <bot_id>-<audio_source_name>.wav  (spaces → underscores)
				// Falls back to baseName (session ID) when bot_id is not yet known.
				botPart := sanitizeAudioSourceForFile(result.BotID)
				if botPart == "" {
					botPart = baseName
				}
				namePart := sanitizeAudioSourceForFile(result.AudioSourceName)
				if namePart == "" {
					namePart = sanitizeAudioSourceForFile(sourceID)
				}
				fileName := botPart + "-" + namePart + ".wav"
				outPath := filepath.Join(audioDir, fileName)
				newWriter, writerErr := newWavWriter(outPath)
				if writerErr != nil {
					slog.Error("failed to create wav file", "path", outPath, "audio_source_id", sourceID, "error", writerErr)
				} else {
					writers[sourceID] = newWriter
					ww = newWriter
					slog.Info("wav recording started", "path", outPath, "audio_source_id", sourceID)
				}
			}

			if ww != nil {
				if err := ww.writeChunk(result.AudioChunk); err != nil {
					slog.Warn("failed to write wav chunk", "audio_source_id", sourceID, "error", err)
				}
			}
		}

		slog.Info("processed realtime event",
			"event", result.Event,
			"bot_id", result.BotID,
			"audio_source_id", result.AudioSourceID,
			"audio_participant_id", result.AudioParticipantID,
			"audio_source_name", result.AudioSourceName,
			"audio_bytes", result.AudioBytes,
			"details", result.Details,
		)
	}
}

func normalizeAudioSourceID(sourceID string) string {
	trimmed := strings.TrimSpace(sourceID)
	if trimmed == "" {
		return "mixed"
	}
	return trimmed
}

func sanitizeAudioSourceForFile(sourceID string) string {
	v := strings.TrimSpace(sourceID)
	if v == "" {
		return "mixed"
	}

	var b strings.Builder
	b.Grow(len(v))
	for _, r := range v {
		switch {
		case r >= 'a' && r <= 'z':
			b.WriteRune(r)
		case r >= 'A' && r <= 'Z':
			b.WriteRune(r)
		case r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == '-' || r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}

	token := strings.Trim(b.String(), "_-.")
	if token == "" {
		return "mixed"
	}
	return token
}
