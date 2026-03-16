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

const wsBinaryMessage = 2

type Service interface {
	CreateBot(ctx context.Context, req dto.CreateBotRequest) (*dto.CreateBotResponse, error)
	ProcessRealtimeMessage(messageType int, payload []byte, fallbackBotID string) (*dto.RealtimeProcessResult, error)
	HandleLifecycleEvent(event dto.LifecycleWebhook) error
}

type Handler struct {
	svc            Service
	webSocketToken string
	webhookSecret  string
	audioDir       string
}

func NewHandler(svc Service, cfg config.RecallConfig) *Handler {
	return &Handler{
		svc:            svc,
		webSocketToken: cfg.WebSocketToken,
		webhookSecret:  cfg.WebhookSecret,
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
	if h.webhookSecret != "" && c.Get("X-Recall-Webhook-Secret") != h.webhookSecret {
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
	if h.webSocketToken == "" {
		return c.Next()
	}

	if c.Query("token") != h.webSocketToken {
		return respondError(c, http.StatusUnauthorized, "invalid websocket ingest token", nil)
	}

	return c.Next()
}

func (h *Handler) HandleRealtimeWebSocket(conn *websocket.Conn) {
	defer conn.Close()

	fallbackBotID := conn.Query("bot_id")

	// Open a WAV file for this connection when audioFileName is provided.
	var ww *wavWriter
	if name := conn.Query("audioFileName"); name != "" {
		safeName := filepath.Base(name)
		if !strings.HasSuffix(safeName, ".wav") {
			safeName += ".wav"
		}
		audioDir := h.audioDir
		if audioDir == "" {
			audioDir = "recordings"
		}
		outPath := filepath.Join(audioDir, safeName)
		var err error
		ww, err = newWavWriter(outPath)
		if err != nil {
			slog.Error("failed to create wav file", "path", outPath, "error", err)
		} else {
			slog.Info("wav recording started", "path", outPath)
			defer func() {
				if err := ww.finalize(); err != nil {
					slog.Error("failed to finalize wav file", "path", outPath, "error", err)
				} else {
					slog.Info("wav recording finalized", "path", outPath)
				}
			}()
		}
	}

	for {
		messageType, payload, err := conn.ReadMessage()
		if err != nil {
			slog.Info("realtime websocket closed", "error", err)
			return
		}

		if messageType == wsBinaryMessage && ww != nil {
			if err := ww.writeChunk(payload); err != nil {
				slog.Warn("failed to write wav chunk", "error", err)
			}
		}

		result, err := h.svc.ProcessRealtimeMessage(messageType, payload, fallbackBotID)
		if err != nil {
			slog.Warn("failed to process realtime message", "error", err)
			continue
		}

		slog.Info("processed realtime event",
			"event", result.Event,
			"bot_id", result.BotID,
			"audio_bytes", result.AudioBytes,
			"details", result.Details,
		)
	}
}
