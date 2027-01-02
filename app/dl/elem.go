package dl

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/go-faster/errors"
	"github.com/gotd/td/telegram/peers"
	"github.com/gotd/td/tg"

	"github.com/iyear/tdl/core/dcpool"
	"github.com/iyear/tdl/core/downloader"
	"github.com/iyear/tdl/core/tmedia"
	"github.com/iyear/tdl/core/transport"
	"github.com/iyear/tdl/core/util/tutil"
)

type iterElem struct {
	id         int // tracker id for progress tracking
	logicalPos int // logical position for resume/finished tracking

	from    peers.Peer
	fromMsg *tg.Message

	mu   sync.RWMutex
	file *tmedia.Media

	tmpPath string
	pool    dcpool.Pool
	media   mediaSelector
	opts    Options
}

func (i *iterElem) File() downloader.File { return i }

func (i *iterElem) To() io.WriterAt { return nil }

func (i *iterElem) AsTakeout() bool { return i.opts.Takeout }

func (i *iterElem) Location() tg.InputFileLocationClass {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.file.InputFileLoc
}

func (i *iterElem) Name() string {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.file.Name
}

func (i *iterElem) Size() int64 {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.file.Size
}

func (i *iterElem) DC() int {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.file.DC
}

func (i *iterElem) Date() int64 {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.file.Date
}

// Open defers file creation until a worker actually starts downloading this element,
// capping open FDs to active workers and enabling single-file resume via .tmp.part.
func (i *iterElem) Open(partSize int) (downloader.Target, error) {
	if err := os.MkdirAll(filepath.Dir(i.tmpPath), 0o755); err != nil {
		return nil, errors.Wrap(err, "create dir")
	}

	return openPartTarget(i.tmpPath, partMeta{
		DialogID:  i.from.ID(),
		MessageID: int64(i.fromMsg.ID),
		FileSize:  i.Size(),
		PartSize:  partSize,
	}, i.opts.Restart, i.opts.Preallocate)
}

// Refresh re-fetches the Telegram message to renew an expired FileReference during long retries.
func (i *iterElem) Refresh(ctx context.Context) error {
	msg, err := tutil.GetSingleMessage(ctx, i.pool.Default(ctx), i.from.InputPeer(), i.fromMsg.ID)
	if err != nil {
		if transport.IsTransientMetadataError(err) {
			i.pool.ResetDefault()
		}
		return err
	}

	primary, ok := tmedia.GetMedia(msg)
	if !ok {
		return tutil.ErrMessageDeleted
	}

	selected := i.media.selectMedia(msg.Media, primary)
	i.mu.Lock()
	i.file = selected.Media
	i.mu.Unlock()
	return nil
}
