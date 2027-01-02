package dl

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/AlecAivazis/survey/v2"
	"github.com/fatih/color"
	"github.com/go-faster/errors"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/peers"
	"go.uber.org/multierr"
	"go.uber.org/zap"

	"github.com/iyear/tdl/core/dcpool"
	"github.com/iyear/tdl/core/downloader"
	"github.com/iyear/tdl/core/logctx"
	"github.com/iyear/tdl/core/storage"
	"github.com/iyear/tdl/core/tclient"
	"github.com/iyear/tdl/pkg/key"
	"github.com/iyear/tdl/pkg/prog"
	"github.com/iyear/tdl/pkg/tmessage"
	"github.com/iyear/tdl/pkg/utils"
)

type Options struct {
	Dir          string
	RewriteExt   bool
	SkipSame     bool
	Template     string
	URLs         []string
	Files        []string
	Include      []string
	Exclude      []string
	Desc         bool
	Takeout      bool
	Group        bool // auto detect grouped message
	VideoQuality VideoQuality
	Preallocate  bool
	Format       string // "text" (default) or "json" (NDJSON)
	Output       io.Writer

	// resume opts
	Continue, Restart bool

	// runtime transfer parameters injected by caller
	PoolSize          int
	FilePoolSize      int
	Threads           int
	Limit             int
	Delay             time.Duration
	ReconnectTimeout  time.Duration
	DisableProgressPS bool
}

type parser struct {
	Data   []string
	Parser tmessage.ParseSource
}

func Run(ctx context.Context, c *telegram.Client, kvd storage.Storage, opts Options) (rerr error) {
	format := strings.ToLower(strings.TrimSpace(opts.Format))
	if format == "" {
		format = FormatText
	}
	if format != FormatText && format != FormatJSON {
		return errors.Errorf("unsupported format %q (want %q or %q)", opts.Format, FormatText, FormatJSON)
	}

	pool := dcpool.New(c, dcpool.Options{
		Size:        int64(opts.PoolSize),
		FileSize:    int64(opts.FilePoolSize),
		Middlewares: tclient.NewDefaultMiddlewares(ctx, opts.ReconnectTimeout),
	})
	defer multierr.AppendInvoke(&rerr, multierr.Close(pool))

	parsers := []parser{
		{Data: opts.URLs, Parser: tmessage.FromURL(ctx, pool, kvd, opts.URLs)},
		{Data: opts.Files, Parser: tmessage.FromFile(ctx, pool, kvd, opts.Files, true)},
	}
	dialogs, err := collectDialogs(ctx, pool, parsers)
	if err != nil {
		return err
	}
	logctx.From(ctx).Debug("Collect dialogs",
		zap.Any("dialogs", dialogs))

	selector := newMediaSelector(ctx, c.API(), opts.VideoQuality)
	manager := peers.Options{Storage: storage.NewPeers(kvd)}.Build(pool.Default(ctx))

	it, err := newIter(pool, manager, dialogs, opts, opts.Delay)
	if err != nil {
		return err
	}
	it.media = selector

	jsonMode := format == FormatJSON
	resumedCount := 0
	if !opts.Restart {
		// JSON 机制模式绝不触发终端交互提问，自动续传已有进度。
		resumedCount, err = resume(ctx, kvd, it, !opts.Continue && !jsonMode, jsonMode)
		if err != nil {
			return err
		}
	} else if !jsonMode {
		color.Yellow("Restart download by 'restart' flag")
	}

	threads := opts.Threads
	if threads <= 0 {
		threads = 4
	}
	limit := opts.Limit
	if limit <= 0 {
		limit = 2
	}

	logctx.From(ctx).Info("Start download",
		zap.String("dir", opts.Dir),
		zap.String("format", format),
		zap.Bool("preallocate", opts.Preallocate),
		zap.Bool("rewrite_ext", opts.RewriteExt),
		zap.Bool("skip_same", opts.SkipSame),
		zap.Int("threads", threads),
		zap.Int("limit", limit))

	if jsonMode {
		out := opts.Output
		if out == nil {
			out = os.Stdout
		}
		jp := newJSONProgress(out, it, opts)
		defer func() {
			saveCtx := context.WithoutCancel(ctx)
			if rerr != nil || jp.Failed() > 0 {
				multierr.AppendInto(&rerr, saveProgress(saveCtx, kvd, it))
			} else {
				multierr.AppendInto(&rerr, kvd.Delete(saveCtx, key.Resume(it.Fingerprint())))
			}
			jp.EmitSummary(it.Total(), len(it.Finished()), jp.Failed(), it.SkippedDeleted())
		}()

		jp.EmitStart(it.Total(), resumedCount)
		return downloader.New(downloader.Options{
			Pool:     pool,
			Threads:  threads,
			Iter:     it,
			Progress: jp,
		}).Download(ctx, limit)
	}

	dlProgress := prog.New(utils.Byte.FormatBinaryBytes)
	dlProgress.SetNumTrackersExpected(it.Total())
	pinned := prog.NewPinned(dlProgress)

	monitorCtx, cancelMonitor := context.WithCancel(ctx)
	var waitPS func()
	if !opts.DisableProgressPS {
		waitPS = pinned.StartPS(monitorCtx)
	}

	progHandler := newProgress(dlProgress, pinned, it, opts)
	defer func() { // save progress
		saveCtx := context.WithoutCancel(ctx)
		if rerr != nil || progHandler.Failed() > 0 { // download is interrupted or partially failed
			multierr.AppendInto(&rerr, saveProgress(saveCtx, kvd, it))
		} else { // if finished, we should clear resume key
			multierr.AppendInto(&rerr, kvd.Delete(saveCtx, key.Resume(it.Fingerprint())))
		}
	}()
	waitMonitor := progHandler.StartMonitor(monitorCtx)

	color.Green("All files will be downloaded to '%s' dir", opts.Dir)

	prog.Start(dlProgress)
	defer func() {
		cancelMonitor()
		waitMonitor()
		if waitPS != nil {
			waitPS()
		}
		prog.Wait(ctx, dlProgress)

		// Notify user if any messages were skipped due to deletion
		if skipped := it.SkippedDeleted(); skipped > 0 {
			deletedIDs := it.DeletedIDs()
			if len(deletedIDs) <= 5 {
				color.Yellow("⚠️  %d message(s) were skipped because they were deleted: %v", skipped, deletedIDs)
			} else {
				color.Yellow("⚠️  %d message(s) were skipped because they were deleted: %v... and %d more",
					skipped, deletedIDs[:5], len(deletedIDs)-5)
			}
		}
	}()

	return downloader.New(downloader.Options{
		Pool:     pool,
		Threads:  threads,
		Iter:     it,
		Progress: progHandler,
	}).Download(ctx, limit)
}

func collectDialogs(ctx context.Context, pool dcpool.Pool, parsers []parser) ([][]*tmessage.Dialog, error) {
	var dialogs [][]*tmessage.Dialog
	for _, p := range parsers {
		var d []*tmessage.Dialog
		err := retryMetadata(ctx, pool, func() error {
			var perr error
			d, perr = tmessage.Parse(p.Parser)
			return perr
		})
		if err != nil {
			return nil, err
		}
		dialogs = append(dialogs, d)
	}
	return dialogs, nil
}

func resume(ctx context.Context, kvd storage.Storage, iter *iter, ask, silent bool) (int, error) {
	logctx.From(ctx).Debug("Check resume key",
		zap.String("fingerprint", iter.Fingerprint()))

	b, err := kvd.Get(ctx, key.Resume(iter.Fingerprint()))
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return 0, err
	}
	if len(b) == 0 { // no progress
		return 0, nil
	}

	finished := make(map[int]struct{})
	if err = json.Unmarshal(b, &finished); err != nil {
		return 0, err
	}

	// finished is empty, no need to resume
	if len(finished) == 0 {
		return 0, nil
	}

	confirm := false
	resumeStr := fmt.Sprintf("Found unfinished download, continue from '%d/%d'", len(finished), iter.Total())
	if ask {
		if err = survey.AskOne(&survey.Confirm{
			Message: color.YellowString(resumeStr + "?"),
		}, &confirm); err != nil {
			return 0, err
		}
	} else {
		if !silent {
			color.Yellow(resumeStr)
		}
		confirm = true
	}

	logctx.From(ctx).Debug("Resume download",
		zap.Int("finished", len(finished)))

	if !confirm {
		// clear resume key
		return 0, kvd.Delete(ctx, key.Resume(iter.Fingerprint()))
	}

	iter.SetFinished(finished)
	return len(finished), nil
}

func saveProgress(ctx context.Context, kvd storage.Storage, it *iter) error {
	finished := it.Finished()
	logctx.From(ctx).Debug("Save progress",
		zap.Int("finished", len(finished)))

	b, err := json.Marshal(finished)
	if err != nil {
		return err
	}
	return kvd.Set(ctx, key.Resume(it.Fingerprint()), b)
}
