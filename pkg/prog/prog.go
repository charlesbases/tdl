package prog

import (
	"context"
	"time"

	"github.com/fatih/color"
	"github.com/jedib0t/go-pretty/v6/progress"
	"github.com/jedib0t/go-pretty/v6/text"
	tsize "github.com/kopoli/go-terminal-size"
)

func New(formatter progress.UnitsFormatter) progress.Writer {
	pw := progress.NewWriter()
	pw.SetAutoStop(false)

	width := 100
	if size, err := tsize.GetSize(); err == nil && size.Width > 0 {
		width = size.Width
	}
	// 窄终端下兜底最小宽度，避免扣减尾部后传给 go-pretty 负数导致渲染错乱。
	if width < 80 {
		width = 80
	}
	width -= 50 // tail length
	pw.SetTrackerLength(width / 5)
	pw.SetMessageWidth(width * 3 / 5)
	pw.SetStyle(progress.StyleDefault)
	pw.SetTrackerPosition(progress.PositionRight)
	pw.SetUpdateFrequency(time.Millisecond * 100)
	pw.Style().Colors = progress.StyleColorsExample
	pw.Style().Colors.Message = text.Colors{text.FgBlue}
	pw.Style().Options.PercentFormat = "%4.1f%%"
	pw.Style().Visibility.TrackerOverall = true
	pw.Style().Visibility.ETA = true
	pw.Style().Visibility.ETAOverall = false
	pw.Style().Visibility.Speed = true
	pw.Style().Visibility.SpeedOverall = true
	pw.Style().Visibility.Pinned = true
	pw.Style().Options.TimeInProgressPrecision = time.Millisecond
	pw.Style().Options.SpeedOverallFormatter = formatter
	pw.Style().Options.ErrorString = color.RedString("failed!")
	pw.Style().Options.DoneString = color.GreenString("done!")

	return pw
}

// Start starts pw.Render in a background goroutine and waits until rendering has
// begun so an immediately following Wait cannot race ahead and leak Render().
func Start(pw progress.Writer) {
	go pw.Render()
	deadline := time.Now().Add(time.Second)
	for !pw.IsRenderInProgress() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	// 等待 initForRender 完成 p.done channel 初始化，避免紧随其后的 Stop 写入 nil channel。
	time.Sleep(5 * time.Millisecond)
}

func Wait(ctx context.Context, pw progress.Writer) {
	stopped := false
	var cancelDeadline time.Time

	for pw.IsRenderInProgress() {
		select {
		case <-ctx.Done():
			if !stopped {
				// 取消时主动停止渲染协程及其 100ms ticker，防止协程泄漏。
				pw.Stop()
				stopped = true
				cancelDeadline = time.Now().Add(500 * time.Millisecond)
			}
			if time.Now().After(cancelDeadline) {
				return
			}
		default:
			if pw.LengthActive() == 0 && !stopped {
				pw.Stop()
				stopped = true
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
}
