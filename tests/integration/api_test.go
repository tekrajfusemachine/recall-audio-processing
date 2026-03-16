package integration_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"recall-audio-processing/internal/api"
	"recall-audio-processing/internal/config"
	"recall-audio-processing/internal/middleware"

	"github.com/gofiber/fiber/v2"
)

func newRecallMockServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/bot" {
			t.Fatalf("unexpected path: %s", r.URL.Path)
		}
		if r.Method != http.MethodPost {
			t.Fatalf("unexpected method: %s", r.Method)
		}
		if r.Header.Get("Authorization") == "" {
			t.Fatalf("missing authorization header")
		}

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"bot_123","status":"joining"}`))
	}))
}

func newTestApp(t *testing.T, recallBaseURL string) *fiber.App {
	t.Helper()
	t.Setenv("RECALL_API_KEY", "test-recall-key")
	t.Setenv("API_KEY", "test-api-key")
	t.Setenv("RECALL_PUBLIC_WS_URL", "wss://test.ngrok.app/ws/meeting-stream")
	t.Setenv("RECALL_API_BASE_URL", recallBaseURL)

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	app := fiber.New(fiber.Config{ErrorHandler: middleware.ErrorHandler})
	api.RegisterRoutes(app, cfg)
	return app
}

// mustTest runs the request against app and fatally fails if the transport
// errors or if the response status does not match wantStatus.
func mustTest(t *testing.T, app *fiber.App, req *http.Request, wantStatus int) *http.Response {
	t.Helper()
	resp, err := app.Test(req)
	if err != nil {
		t.Fatalf("app.Test: %v", err)
	}
	if resp.StatusCode != wantStatus {
		t.Fatalf("expected %d, got %d", wantStatus, resp.StatusCode)
	}
	return resp
}

func TestHealth(t *testing.T) {
	recallMock := newRecallMockServer(t)
	defer recallMock.Close()

	app := newTestApp(t, recallMock.URL+"/api/v1")
	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	mustTest(t, app, req, http.StatusOK)
}

func TestCreateBot_Unauthorized(t *testing.T) {
	recallMock := newRecallMockServer(t)
	defer recallMock.Close()

	app := newTestApp(t, recallMock.URL+"/api/v1")
	req := httptest.NewRequest(http.MethodPost, "/v1/bots", strings.NewReader(`{"meeting_url":"https://zoom.us/j/123"}`))
	req.Header.Set("Content-Type", fiber.MIMEApplicationJSON)
	mustTest(t, app, req, http.StatusUnauthorized)
}

func TestCreateBot_Success(t *testing.T) {
	recallMock := newRecallMockServer(t)
	defer recallMock.Close()

	app := newTestApp(t, recallMock.URL+"/api/v1")
	req := httptest.NewRequest(http.MethodPost, "/v1/bots", strings.NewReader(`{"meeting_url":"https://zoom.us/j/123"}`))
	req.Header.Set("Content-Type", fiber.MIMEApplicationJSON)
	req.Header.Set("X-API-Key", "test-api-key")

	resp := mustTest(t, app, req, http.StatusCreated)
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "bot_123") {
		t.Fatalf("expected bot id in response, got: %s", string(body))
	}
}

func TestLifecycleWebhook_Accepted(t *testing.T) {
	recallMock := newRecallMockServer(t)
	defer recallMock.Close()

	app := newTestApp(t, recallMock.URL+"/api/v1")
	req := httptest.NewRequest(http.MethodPost, "/webhooks/recall/lifecycle", strings.NewReader(`{"event":"bot.call_ended","data":{"bot_id":"bot_123"}}`))
	req.Header.Set("Content-Type", fiber.MIMEApplicationJSON)
	mustTest(t, app, req, http.StatusAccepted)
}

func TestRealtimeWebSocket_UpgradeRequired(t *testing.T) {
	recallMock := newRecallMockServer(t)
	defer recallMock.Close()

	app := newTestApp(t, recallMock.URL+"/api/v1")
	req := httptest.NewRequest(http.MethodGet, "/ws/meeting-stream", nil)
	mustTest(t, app, req, fiber.StatusUpgradeRequired)
}
