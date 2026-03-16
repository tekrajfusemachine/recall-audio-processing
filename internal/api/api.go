package api

import (
	"recall-audio-processing/internal/config"
	"recall-audio-processing/internal/middleware"
	"recall-audio-processing/internal/recall"
	"recall-audio-processing/internal/services"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/websocket/v2"
)

// RegisterRoutes wires all middleware and route handlers onto app using cfg.
func RegisterRoutes(app *fiber.App, cfg *config.Config) {
	svc := services.NewRecallService(cfg.Recall)
	h := recall.NewHandler(svc, cfg.Recall)
	app.Hooks().OnShutdown(func() error {
		return svc.Close()
	})

	app.Use(middleware.Logger())
	app.Get("/", func(c *fiber.Ctx) error {
		return c.SendString("hello")
	})
	app.Get("/health", func(c *fiber.Ctx) error {
		return c.JSON(fiber.Map{"status": "ok"})
	})
	v1 := app.Group("/v1", middleware.APIKeyAuth(cfg.Auth.APIKeyHeader, cfg.Auth.APIKey))
	v1.Post("/bots", h.CreateBot)

	app.Post("/webhooks/recall/lifecycle", h.LifecycleWebhook)

	app.Use("/ws/meeting-stream", h.WebSocketAuthMiddleware)
	app.Get("/ws/meeting-stream", func(c *fiber.Ctx) error {
		if websocket.IsWebSocketUpgrade(c) {
			return c.Next()
		}
		return fiber.ErrUpgradeRequired
	}, websocket.New(h.HandleRealtimeWebSocket))
}
