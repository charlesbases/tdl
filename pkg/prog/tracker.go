package prog

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jedib0t/go-pretty/v6/progress"

	"github.com/iyear/tdl/pkg/ps"
)

func AppendTracker(pw progress.Writer, formatter progress.UnitsFormatter, message string, total int64) *progress.Tracker {
	units := progress.UnitsBytes
	units.Formatter = formatter

	tracker := progress.Tracker{
		Message: message,
		Total:   total,
		Units:   units,
	}

	pw.AppendTracker(&tracker)

	return &tracker
}

// EnablePS enables pinned messages with ps info: cpu, memory, goroutines
func EnablePS(ctx context.Context, pw progress.Writer) {
	NewPinned(pw).StartPS(ctx)
}

// Pinned coordinates pinned header lines so PS stats and stall/retry alerts
// share SetPinnedMessages without overwriting each other.
type Pinned struct {
	mu     sync.Mutex
	pw     progress.Writer
	psLine string
	alerts []string
}

func NewPinned(pw progress.Writer) *Pinned {
	return &Pinned{pw: pw}
}

func (p *Pinned) SetPS(line string) {
	p.mu.Lock()
	if p.psLine == line {
		p.mu.Unlock()
		return
	}
	p.psLine = line
	p.flushLocked()
	p.mu.Unlock()
}

func (p *Pinned) SetAlerts(alerts []string) {
	p.mu.Lock()
	if slices.Equal(p.alerts, alerts) {
		p.mu.Unlock()
		return
	}
	p.alerts = slices.Clone(alerts)
	p.flushLocked()
	p.mu.Unlock()
}

func (p *Pinned) flushLocked() {
	lines := make([]string, 0, 1+len(p.alerts))
	if p.psLine != "" {
		lines = append(lines, p.psLine)
	}
	lines = append(lines, p.alerts...)
	p.pw.SetPinnedMessages(lines...)
}

// StartPS starts the periodic PS pinned line updater and returns a wait function
// that guarantees the ticker goroutine has exited after ctx is canceled.
func (p *Pinned) StartPS(ctx context.Context) func() {
	done := make(chan struct{})
	go func() {
		defer close(done)
		update := func() { p.SetPS(strings.Join(ps.Humanize(ctx), " ")) }
		update()

		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				p.SetPS("")
				return
			case <-ticker.C:
				update()
			}
		}
	}()
	return func() { <-done }
}
