package dl

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gabriel-vasile/mimetype"
	"github.com/go-faster/errors"

	"github.com/iyear/tdl/core/downloader"
	"github.com/iyear/tdl/core/util/fsutil"
)

const (
	FormatText = "text"
	FormatJSON = "json"
)

// finalizeTempFile verifies the downloaded temp file size, optionally rewrites its extension,
// atomically renames it to its final destination, sets mtime, and removes .tmp.part only after success.
func finalizeTempFile(elem *iterElem, rewriteExt bool) (string, error) {
	if expected := elem.Size(); expected > 0 {
		stat, err := os.Stat(elem.tmpPath)
		if err != nil {
			return "", errors.Wrap(err, "stat temp file")
		}
		if stat.Size() < expected {
			return "", errors.Errorf("incomplete temp file: got %d bytes, want %d", stat.Size(), expected)
		}
		if stat.Size() > expected {
			if err := os.Truncate(elem.tmpPath, expected); err != nil {
				return "", errors.Wrap(err, "truncate temp file")
			}
		}
	}

	newfile := strings.TrimSuffix(filepath.Base(elem.tmpPath), tempExt)

	if rewriteExt {
		mime, err := mimetype.DetectFile(elem.tmpPath)
		if err != nil {
			return "", errors.Wrap(err, "detect mime")
		}
		ext := mime.Extension()
		if ext != "" && filepath.Ext(newfile) != ext {
			newfile = fsutil.GetNameWithoutExt(newfile) + ext
		}
	}

	newpath := filepath.Join(filepath.Dir(elem.tmpPath), newfile)
	if err := os.Rename(elem.tmpPath, newpath); err != nil {
		return "", errors.Wrap(err, "rename file")
	}

	if date := elem.Date(); date > 0 {
		fileTime := time.Unix(date, 0)
		if err := os.Chtimes(newpath, fileTime, fileTime); err != nil {
			return "", errors.Wrap(err, "set file time")
		}
	}

	_ = os.Remove(partMetaPath(elem.tmpPath))
	return newpath, nil
}

type jsonEvent struct {
	Event          string `json:"event"`
	ID             *int   `json:"id,omitempty"`
	DialogID       int64  `json:"dialog_id,omitempty"`
	MessageID      int    `json:"message_id,omitempty"`
	File           string `json:"file,omitempty"`
	Path           string `json:"path,omitempty"`
	Size           int64  `json:"size,omitempty"`
	Downloaded     int64  `json:"downloaded,omitempty"`
	Total          int64  `json:"total,omitempty"`
	Resume         bool   `json:"resume,omitempty"`
	Resumed        int    `json:"resumed,omitempty"`
	Done           int    `json:"done,omitempty"`
	Failed         int64  `json:"failed,omitempty"`
	SkippedDeleted int64  `json:"skipped_deleted,omitempty"`
	Attempt        int    `json:"attempt,omitempty"`
	TotalRetries   int    `json:"total_retries,omitempty"`
	NextRetryMs    int64  `json:"next_retry_ms,omitempty"`
	StalledMs      int64  `json:"stalled_ms,omitempty"`
	Error          string `json:"error,omitempty"`
}

// jsonProgress emits raw factual NDJSON lifecycle events to out without terminal rendering.
type jsonProgress struct {
	out  io.Writer
	it   *iter
	opts Options

	mu     sync.Mutex
	enc    *json.Encoder
	failed atomic.Int64
}

func newJSONProgress(out io.Writer, it *iter, opts Options) *jsonProgress {
	return &jsonProgress{
		out:  out,
		it:   it,
		opts: opts,
		enc:  json.NewEncoder(out),
	}
}

func (p *jsonProgress) emit(ev jsonEvent) {
	p.mu.Lock()
	_ = p.enc.Encode(ev)
	p.mu.Unlock()
}

func (p *jsonProgress) EmitStart(total, resumed int) {
	p.emit(jsonEvent{
		Event:   "start",
		Total:   int64(total),
		Resumed: resumed,
	})
}

func (p *jsonProgress) EmitSummary(total, done int, failed, skippedDeleted int64) {
	p.emit(jsonEvent{
		Event:          "summary",
		Total:          int64(total),
		Done:           done,
		Failed:         failed,
		SkippedDeleted: skippedDeleted,
	})
}

func (p *jsonProgress) Failed() int64 {
	return p.failed.Load()
}

func (p *jsonProgress) OnAdd(elem downloader.Elem) {
	e := elem.(*iterElem)
	id := e.id
	p.emit(jsonEvent{
		Event:     "add",
		ID:        &id,
		DialogID:  e.from.ID(),
		MessageID: e.fromMsg.ID,
		File:      e.Name(),
		Path:      strings.TrimSuffix(e.tmpPath, tempExt),
		Size:      e.Size(),
	})
}

func (p *jsonProgress) OnDownload(elem downloader.Elem, state downloader.ProgressState) {
	e := elem.(*iterElem)
	id := e.id
	p.emit(jsonEvent{
		Event:      "progress",
		ID:         &id,
		Downloaded: state.Downloaded,
		Total:      state.Total,
		Resume:     state.Resumed,
	})
}

func (p *jsonProgress) OnRetry(elem downloader.Elem, state downloader.RetryState) {
	e := elem.(*iterElem)
	id := e.id
	var stalledMs int64
	if !state.StalledSince.IsZero() {
		stalledMs = max(int64(0), time.Since(state.StalledSince).Milliseconds())
	}
	errMsg := ""
	if state.Err != nil {
		errMsg = state.Err.Error()
	}
	p.emit(jsonEvent{
		Event:        "retry",
		ID:           &id,
		Attempt:      state.Attempt,
		TotalRetries: state.TotalRetries,
		NextRetryMs:  state.NextRetryIn.Milliseconds(),
		StalledMs:    stalledMs,
		Error:        errMsg,
	})
}

func (p *jsonProgress) OnDone(elem downloader.Elem, err error) {
	e := elem.(*iterElem)
	id := e.id

	if err != nil {
		if errors.Is(err, context.Canceled) {
			p.emit(jsonEvent{
				Event: "done",
				ID:    &id,
				Path:  strings.TrimSuffix(e.tmpPath, tempExt),
				Error: err.Error(),
			})
			return
		}

		p.failed.Add(1)
		removePartFiles(e.tmpPath)
		p.emit(jsonEvent{
			Event: "done",
			ID:    &id,
			Path:  strings.TrimSuffix(e.tmpPath, tempExt),
			Error: err.Error(),
		})
		return
	}

	finalPath, postErr := finalizeTempFile(e, p.opts.RewriteExt)
	if postErr != nil {
		p.failed.Add(1)
		p.emit(jsonEvent{
			Event: "done",
			ID:    &id,
			Path:  strings.TrimSuffix(e.tmpPath, tempExt),
			Error: errors.Wrap(postErr, "post file").Error(),
		})
		return
	}

	p.it.Finish(e.logicalPos)
	p.emit(jsonEvent{
		Event: "done",
		ID:    &id,
		Path:  finalPath,
		Size:  e.Size(),
	})
}
