package unit_test

import (
"net/http"
"testing"

"recall-audio-processing/internal/middleware"

"github.com/gofiber/fiber/v2"
)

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

// newAPIKeyTestApp builds a minimal Fiber app protected by APIKeyAuth on
// "X-API-Key" / "secret", with a single GET "/" that returns "ok".
func newAPIKeyTestApp() *fiber.App {
app := fiber.New()
app.Use(middleware.APIKeyAuth("X-API-Key", "secret"))
app.Get("/", func(c *fiber.Ctx) error { return c.SendString("ok") })
return app
}
