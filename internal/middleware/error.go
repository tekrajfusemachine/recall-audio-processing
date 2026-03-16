package middleware

import (
	"log/slog"
	"net/http"

	"recall-audio-processing/internal/dto"

	"github.com/gofiber/fiber/v2"
)

// ErrorHandler is a Fiber ErrorHandler that converts errors into consistent
// JSON error responses and logs unexpected failures.
func ErrorHandler(c *fiber.Ctx, err error) error {
	code := http.StatusInternalServerError
	message := "internal server error"

	if e, ok := err.(*fiber.Error); ok {
		code = e.Code
		message = e.Message
	}

	if code >= http.StatusInternalServerError {
		slog.Error("unhandled error", "path", c.Path(), "error", err)
	}

	return c.Status(code).JSON(dto.ErrorResponse{
		Code:  code,
		Error: message,
	})
}
