package dl

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fatih/color"
	"github.com/gabriel-vasile/mimetype"
	"github.com/go-faster/errors"
	"github.com/gotd/td/tgerr"
	pw "github.com/jedib0t/go-pretty/v6/progress"

	"github.com/iyear/tdl/core/downloader"
	"github.com/iyear/tdl/core/util/fsutil"
	"github.com/iyear/tdl/pkg/prog"
	"github.com/iyear/tdl/pkg/utils"
)

const (
	defaultStallThreshold = 15 * time.Second
	stallTickInterval     = time.Second
)

type trackerEntry struct {
	id             int
	tracker        *pw.Tracker
	baseMessage    string
	fileName       string
	lastProgressAt time.Time
	stalledSince   time.Time
	stallRetries   int
	totalRetries   int
	lastErr        string
	nextRetryAt    time.Time
	showingStall   bool
}

type progress struct {
	pw             pw.Writer
	pinned         *prog.Pinned
	opts           Options
	it             *iter
	stallThreshold time.Duration

	mu      sync.Mutex
	entries map[int]*trackerEntry
	failed  atomic.Int64
}

func (p *progress) Failed() int64 {
	return p.failed.Load()
}

func newProgress(p pw.Writer, pinned *prog.Pinned, it *iter, opts Options) *progress {
	return &progress{
		pw:             p,
		pinned:         pinned,
		opts:           opts,
		it:             it,
		stallThreshold: defaultStallThreshold,
		entries:        make(map[int]*trackerEntry),
	}
}

// StartMonitor starts a single shared 1s ticker that updates stall duration and retry
// counts across all active downloads, returning a wait function for clean teardown.
func (p *progress) StartMonitor(ctx context.Context) func() {
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(stallTickInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				p.pinned.SetAlerts(nil)
				return
			case now := <-ticker.C:
				p.refreshStatus(now)
			}
		}
	}()
	return func() { <-done }
}

func (p *progress) OnAdd(elem downloader.Elem) {
	e := elem.(*iterElem)
	baseMsg := p.processMessage(elem)
	tracker := prog.AppendTracker(p.pw, utils.Byte.FormatBinaryBytes, baseMsg, elem.File().Size())

	now := time.Now()
	p.mu.Lock()
	p.entries[e.id] = &trackerEntry{
		id:             e.id,
		tracker:        tracker,
		baseMessage:    baseMsg,
		fileName:       strings.TrimSuffix(filepath.Base(e.tmpPath), tempExt),
		lastProgressAt: now,
	}
	p.mu.Unlock()
}

func (p *progress) OnDownload(elem downloader.Elem, state downloader.ProgressState) {
	e := elem.(*iterElem)
	now := time.Now()

	p.mu.Lock()
	entry, ok := p.entries[e.id]
	if !ok {
		p.mu.Unlock()
		return
	}

	entry.lastProgressAt = now
	entry.stalledSince = time.Time{}
	entry.stallRetries = 0
	entry.lastErr = ""
	entry.nextRetryAt = time.Time{}

	clearStall := entry.showingStall
	entry.showingStall = false
	tracker := entry.tracker
	baseMsg := entry.baseMessage
	p.mu.Unlock()

	tracker.UpdateTotal(state.Total)
	// 在 OnDone 完成落盘重命名前不让 tracker 提前触发 done，避免重命名失败后无法标错。
	val := state.Downloaded
	if state.Total > 0 && val >= state.Total {
		val = state.Total - 1
	}
	tracker.SetValue(val)

	if clearStall {
		tracker.UpdateMessage(baseMsg)
		p.refreshStatus(now)
	}
}

func (p *progress) OnRetry(elem downloader.Elem, state downloader.RetryState) {
	e := elem.(*iterElem)
	now := time.Now()

	p.mu.Lock()
	entry, ok := p.entries[e.id]
	if !ok {
		p.mu.Unlock()
		return
	}

	entry.stallRetries = state.Attempt
	entry.totalRetries = state.TotalRetries
	entry.lastErr = shortErrorLabel(state.Err)
	entry.nextRetryAt = now.Add(state.NextRetryIn)
	if entry.stalledSince.IsZero() {
		entry.stalledSince = entry.lastProgressAt
	}
	p.mu.Unlock()

	p.refreshStatus(now)
}

func (p *progress) OnDone(elem downloader.Elem, err error) {
	e := elem.(*iterElem)

	p.mu.Lock()
	entry, ok := p.entries[e.id]
	if ok {
		delete(p.entries, e.id)
	}
	p.mu.Unlock()

	if !ok {
		return
	}

	t := entry.tracker
	if entry.showingStall {
		t.UpdateMessage(entry.baseMessage)
	}
	p.refreshStatus(time.Now())

	if err != nil {
		if errors.Is(err, context.Canceled) {
			// 用户取消时保留 .tmp 与 .tmp.part，供下次启动单文件断点续传。
			t.MarkAsErrored()
			return
		}

		p.failed.Add(1)
		p.fail(t, elem, err)
		removePartFiles(e.tmpPath)
		return
	}

	// 先校验大小并完成重命名，确认落盘成功后再删 .tmp.part，避免目标被占用导致丢失全部续传进度。
	if err := p.donePost(e); err != nil {
		p.failed.Add(1)
		p.fail(t, elem, errors.Wrap(err, "post file"))
		return
	}
	_ = os.Remove(partMetaPath(e.tmpPath))

	p.it.Finish(e.logicalPos)

	finalSize := max(e.Size(), t.Value())
	t.UpdateTotal(finalSize)
	t.SetValue(finalSize)
	t.MarkAsDone()
}

func (p *progress) refreshStatus(now time.Time) {
	type update struct {
		tracker *pw.Tracker
		msg     string
	}

	var (
		updates []update
		alerts  []string
	)

	p.mu.Lock()
	ids := make([]int, 0, len(p.entries))
	for id := range p.entries {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	for _, id := range ids {
		entry := p.entries[id]
		stalled := entry.stallRetries > 0 || now.Sub(entry.lastProgressAt) >= p.stallThreshold
		if !stalled {
			if entry.showingStall {
				entry.showingStall = false
				updates = append(updates, update{tracker: entry.tracker, msg: entry.baseMessage})
			}
			continue
		}

		since := entry.stalledSince
		if since.IsZero() {
			since = entry.lastProgressAt
		}
		dur := max(time.Second, now.Sub(since).Truncate(time.Second))

		entry.showingStall = true
		updates = append(updates, update{
			tracker: entry.tracker,
			msg:     formatStallPrefix(dur, entry.stallRetries, entry.totalRetries) + " " + entry.baseMessage,
		})
		alerts = append(alerts, formatStallAlert(dur, entry, now))
	}
	p.mu.Unlock()

	for _, u := range updates {
		u.tracker.UpdateMessage(u.msg)
	}
	p.pinned.SetAlerts(alerts)
}

func formatStallPrefix(stalled time.Duration, stallRetries, totalRetries int) string {
	if totalRetries > stallRetries {
		return fmt.Sprintf("[stalled %s, retry #%d (total %d)]", formatDurationShort(stalled), stallRetries, totalRetries)
	}
	return fmt.Sprintf("[stalled %s, retry #%d]", formatDurationShort(stalled), stallRetries)
}

func formatStallAlert(stalled time.Duration, entry *trackerEntry, now time.Time) string {
	retryPart := fmt.Sprintf("retry #%d", entry.stallRetries)
	if entry.totalRetries > entry.stallRetries {
		retryPart = fmt.Sprintf("retry #%d (total %d)", entry.stallRetries, entry.totalRetries)
	}

	detail := "waiting for chunk..."
	if entry.lastErr != "" {
		detail = entry.lastErr
		if rem := entry.nextRetryAt.Sub(now).Truncate(time.Second); rem > 0 {
			detail = fmt.Sprintf("%s (next in %s)", detail, formatDurationShort(rem))
		}
	}

	return fmt.Sprintf("Stalled %s | %s | %s | %s",
		formatDurationShort(stalled),
		retryPart,
		entry.fileName,
		detail,
	)
}

func formatDurationShort(d time.Duration) string {
	secs := int64(d / time.Second)
	if secs < 60 {
		return fmt.Sprintf("%ds", secs)
	}
	mins := secs / 60
	remSecs := secs % 60
	if mins < 60 {
		return fmt.Sprintf("%dm%02ds", mins, remSecs)
	}
	hours := mins / 60
	remMins := mins % 60
	return fmt.Sprintf("%dh%02dm%02ds", hours, remMins, remSecs)
}

func shortErrorLabel(err error) string {
	if err == nil {
		return ""
	}
	if fw, ok := tgerr.AsFloodWait(err); ok {
		return fmt.Sprintf("FLOOD_WAIT %s", formatDurationShort(max(time.Second, fw.Truncate(time.Second))))
	}
	if rpcErr, ok := tgerr.As(err); ok {
		return rpcErr.Type
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "chunk timeout"
	}
	if errors.Is(err, io.EOF) {
		return "EOF"
	}

	msg := strings.TrimSpace(strings.Split(err.Error(), "\n")[0])
	if len(msg) > 48 {
		return msg[:45] + "..."
	}
	return msg
}

func (p *progress) donePost(elem *iterElem) error {
	if expected := elem.Size(); expected > 0 {
		stat, err := os.Stat(elem.tmpPath)
		if err != nil {
			return errors.Wrap(err, "stat temp file")
		}
		if stat.Size() < expected {
			return errors.Errorf("incomplete temp file: got %d bytes, want %d", stat.Size(), expected)
		}
		if stat.Size() > expected {
			if err := os.Truncate(elem.tmpPath, expected); err != nil {
				return errors.Wrap(err, "truncate temp file")
			}
		}
	}

	newfile := strings.TrimSuffix(filepath.Base(elem.tmpPath), tempExt)

	if p.opts.RewriteExt {
		mime, err := mimetype.DetectFile(elem.tmpPath)
		if err != nil {
			return errors.Wrap(err, "detect mime")
		}
		ext := mime.Extension()
		if ext != "" && (filepath.Ext(newfile) != ext) {
			newfile = fsutil.GetNameWithoutExt(newfile) + ext
		}
	}

	newpath := filepath.Join(filepath.Dir(elem.tmpPath), newfile)
	if err := os.Rename(elem.tmpPath, newpath); err != nil {
		return errors.Wrap(err, "rename file")
	}

	// Set file modification time to message date if available
	if date := elem.Date(); date > 0 {
		fileTime := time.Unix(date, 0)
		if err := os.Chtimes(newpath, fileTime, fileTime); err != nil {
			return errors.Wrap(err, "set file time")
		}
	}

	return nil
}

func (p *progress) fail(t *pw.Tracker, elem downloader.Elem, err error) {
	p.pw.Log(color.RedString("%s error: %s", p.elemString(elem), err.Error()))
	t.MarkAsErrored()
}

func (p *progress) processMessage(elem downloader.Elem) string {
	return p.elemString(elem)
}

func (p *progress) elemString(elem downloader.Elem) string {
	e := elem.(*iterElem)
	return fmt.Sprintf("%s(%d):%d -> %s",
		e.from.VisibleName(),
		e.from.ID(),
		e.fromMsg.ID,
		strings.TrimSuffix(e.tmpPath, tempExt))
}
