package middleware

import (
	"net/http"

	"recall-audio-processing/internal/dto"

	"github.com/gofiber/fiber/v2"
)

// APIKeyAuth returns a Fiber middleware that validates the API key supplied
// in the request header identified by headerName against expectedKey.
func APIKeyAuth(headerName, expectedKey string) fiber.Handler {
	return func(c *fiber.Ctx) error {
		key := c.Get(headerName)
		if key == "" {
			return c.Status(http.StatusUnauthorized).JSON(dto.ErrorResponse{
				Code:  http.StatusUnauthorized,
				Error: "missing API key",
			})
		}
		if key != expectedKey {
			return c.Status(http.StatusForbidden).JSON(dto.ErrorResponse{
				Code:  http.StatusForbidden,
				Error: "invalid API key",
			})
		}
		return c.Next()
	}
}
