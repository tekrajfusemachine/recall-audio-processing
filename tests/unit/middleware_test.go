package unit_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"recall-audio-processing/internal/middleware"

	"github.com/gofiber/fiber/v2"
)

func TestAPIKeyAuth_MissingKey(t *testing.T) {
	app := newAPIKeyTestApp()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	mustTest(t, app, req, http.StatusUnauthorized)
}

func TestAPIKeyAuth_InvalidKey(t *testing.T) {
	app := newAPIKeyTestApp()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-API-Key", "wrong")
	mustTest(t, app, req, http.StatusForbidden)
}

func TestAPIKeyAuth_ValidKey(t *testing.T) {
	app := newAPIKeyTestApp()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-API-Key", "secret")
	resp := mustTest(t, app, req, http.StatusOK)
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "ok" {
		t.Errorf("unexpected body: %s", body)
	}
}

func TestErrorHandler_FiberError(t *testing.T) {
	app := fiber.New(fiber.Config{ErrorHandler: middleware.ErrorHandler})
	app.Get("/boom", func(c *fiber.Ctx) error {
		return fiber.ErrNotFound
	})

	req := httptest.NewRequest(http.MethodGet, "/boom", nil)
	mustTest(t, app, req, http.StatusNotFound)
}
