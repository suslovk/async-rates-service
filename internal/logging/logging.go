package logging

import (
	"log/slog"
	"os"

	"github.com/suslovk/async-rates-service/internal/config"
)

// New returns JSON slog logger.
func New(cfg *config.Config) *slog.Logger {
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel})
	return slog.New(h)
}
