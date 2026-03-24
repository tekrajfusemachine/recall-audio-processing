package unit_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"recall-audio-processing/internal/config"
	"recall-audio-processing/internal/dto"
	"recall-audio-processing/internal/recall"

	"github.com/gofiber/fiber/v2"
)

type fakeRecallService struct {
	createBotFn func(ctx context.Context, req dto.CreateBotRequest) (*dto.CreateBotResponse, error)
	lifecycleFn func(event dto.LifecycleWebhook) error
}

func (f fakeRecallService) CreateBot(ctx context.Context, req dto.CreateBotRequest) (*dto.CreateBotResponse, error) {
	if f.createBotFn != nil {
		return f.createBotFn(ctx, req)
	}
	return &dto.CreateBotResponse{BotID: "bot_test", Status: "joining"}, nil
}

func (f fakeRecallService) ProcessRealtimeMessage(messageType int, payload []byte, fallbackBotID string) (*dto.RealtimeProcessResult, error) {
	return &dto.RealtimeProcessResult{Event: "transcript.data", BotID: fallbackBotID}, nil
}

func (f fakeRecallService) HandleLifecycleEvent(event dto.LifecycleWebhook) error {
	if f.lifecycleFn != nil {
		return f.lifecycleFn(event)
	}
	return nil
}

func (f fakeRecallService) ClearSessionState(_ string) {}

func TestCreateBot_Validation(t *testing.T) {
	h := recall.NewHandler(fakeRecallService{}, config.RecallConfig{})
	app := fiber.New()
	app.Post("/v1/bots", h.CreateBot)

	req := httptest.NewRequest(http.MethodPost, "/v1/bots", strings.NewReader(`{"meeting_url":""}`))
	req.Header.Set("Content-Type", fiber.MIMEApplicationJSON)
	mustTest(t, app, req, http.StatusBadRequest)
}

func TestCreateBot_Success(t *testing.T) {
	h := recall.NewHandler(fakeRecallService{}, config.RecallConfig{})
	app := fiber.New()
	app.Post("/v1/bots", h.CreateBot)

	req := httptest.NewRequest(http.MethodPost, "/v1/bots", strings.NewReader(`{"meeting_url":"https://zoom.us/j/123"}`))
	req.Header.Set("Content-Type", fiber.MIMEApplicationJSON)
	mustTest(t, app, req, http.StatusCreated)
}

func TestLifecycleWebhook_SecretValidation(t *testing.T) {
	h := recall.NewHandler(fakeRecallService{}, config.RecallConfig{WebhookAuthKey: "secret"})
	app := fiber.New()
	app.Post("/webhooks/recall/lifecycle", h.LifecycleWebhook)

	req := httptest.NewRequest(http.MethodPost, "/webhooks/recall/lifecycle", strings.NewReader(`{"event":"bot.call_ended"}`))
	req.Header.Set("Content-Type", fiber.MIMEApplicationJSON)
	mustTest(t, app, req, http.StatusUnauthorized)
}

func TestWebSocketAuthMiddleware_InvalidToken(t *testing.T) {
	h := recall.NewHandler(fakeRecallService{}, config.RecallConfig{WebhookAuthKey: "ws-token"})
	app := fiber.New()
	app.Use("/ws/meeting-stream", h.WebSocketAuthMiddleware)
	app.Get("/ws/meeting-stream", func(c *fiber.Ctx) error {
		return c.SendStatus(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/ws/meeting-stream?token=wrong", nil)
	mustTest(t, app, req, http.StatusUnauthorized)
}
