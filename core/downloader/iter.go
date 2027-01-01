package downloader

import (
	"context"
	"io"

	"github.com/gotd/td/tg"
)

type Iter interface {
	Next(ctx context.Context) bool
	Value() Elem
	Err() error
}

type Elem interface {
	File() File
	To() io.WriterAt

	AsTakeout() bool
}

type File interface {
	Location() tg.InputFileLocationClass
	Size() int64
	DC() int
}

// ChunkState tracks completed chunk indices for in-process and cross-restart resume.
type ChunkState interface {
	Has(index int) bool
	MarkDone(index int, written int64) error
	Downloaded() int64
	Flush() error
}

// Target represents a lazily opened download destination owned by a download worker.
type Target interface {
	io.WriterAt
	ChunkState() ChunkState
	Close() error
}

// Opener is an optional extension of Elem that defers file creation until a worker starts.
type Opener interface {
	Open(partSize int) (Target, error)
}

// Refresher is an optional extension of Elem that re-fetches Telegram metadata
// when a long-running retry encounters FILE_REFERENCE_EXPIRED.
type Refresher interface {
	Refresh(ctx context.Context) error
}
