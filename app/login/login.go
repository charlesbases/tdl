package login

import (
	"context"
	"time"

	"github.com/go-faster/errors"

	"github.com/iyear/tdl/pkg/kv"
)

//go:generate go-enum --values --names --flag --nocase

// Type
// ENUM(desktop, code, qr)
type Type int

type Options struct {
	Type             Type
	Desktop          string
	Passcode         string
	Namespace        string
	Proxy            string
	NTP              string
	ReconnectTimeout time.Duration
	HomeDir          string
}

func Run(ctx context.Context, stg kv.Storage, opts Options) error {
	switch opts.Type {
	case TypeDesktop:
		return Desktop(ctx, stg, opts)
	case TypeCode:
		return Code(ctx, stg, opts)
	case TypeQr:
		return QR(ctx, stg, opts)
	default:
		return errors.Errorf("unsupported login type: %s", opts.Type)
	}
}
