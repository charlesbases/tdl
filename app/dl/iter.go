package dl

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"text/template"
	"time"

	"github.com/go-faster/errors"
	"github.com/gotd/td/constant"
	"github.com/gotd/td/telegram/peers"
	"github.com/gotd/td/tg"
	"go.uber.org/atomic"
	"go.uber.org/zap"

	"github.com/iyear/tdl/core/dcpool"
	"github.com/iyear/tdl/core/downloader"
	"github.com/iyear/tdl/core/logctx"
	"github.com/iyear/tdl/core/tmedia"
	"github.com/iyear/tdl/core/transport"
	"github.com/iyear/tdl/core/util/fsutil"
	"github.com/iyear/tdl/core/util/tutil"
	"github.com/iyear/tdl/pkg/filterMap"
	"github.com/iyear/tdl/pkg/tmessage"
	"github.com/iyear/tdl/pkg/tplfunc"
	"github.com/iyear/tdl/pkg/utils"
)

const tempExt = ".tmp"

var (
	metadataMinBackoff = time.Second
	metadataMaxBackoff = 30 * time.Second
)

// retryMetadata retries transient network/proxy/flood errors during message metadata
// resolution while failing fast on local parse errors, deleted messages, or permanent RPC errors.
func retryMetadata(ctx context.Context, dcPool dcpool.Pool, fn func() error) error {
	for attempt := 1; ; attempt++ {
		err := fn()
		if err == nil || ctx.Err() != nil || !transport.IsTransientMetadataError(err) {
			return err
		}

		if attempt >= 2 || errors.Is(err, context.DeadlineExceeded) {
			dcPool.ResetDefault()
		}

		wait := transport.BackoffDelay(err, attempt, metadataMinBackoff, metadataMaxBackoff)
		logctx.From(ctx).Warn("Metadata request failed, retrying",
			zap.Int("attempt", attempt),
			zap.Duration("next_retry_in", wait),
			zap.Error(err),
		)

		if err := transport.Sleep(ctx, wait); err != nil {
			return err
		}
	}
}

type fileTemplate struct {
	DialogID     int64
	MessageID    int
	MessageDate  int64
	FileName     string
	FileCaption  string
	FileSize     string
	DownloadDate int64
}

type albumMessageKey struct {
	peerID    constant.TDLibPeerID
	messageID int
}

type iter struct {
	media   mediaSelector
	pool    dcpool.Pool
	manager *peers.Manager
	dialogs []*tmessage.Dialog
	tpl     *template.Template
	include filterMap.Extensions
	exclude filterMap.Extensions
	opts    Options
	delay   time.Duration

	mu                *sync.Mutex
	finished          map[int]struct{}
	fingerprint       string
	seenAlbumMessages map[albumMessageKey]struct{}
	logicalPos        int // logical position for finished tracking
	dialogIndex       int // physical position: current dialog in dialogs array
	messageIndex      int // physical position: current message in dialog.Messages array

	// 同 dialog 复用 Peer 并按 100 条批量预取消息，消除逐条 RPC 往返。
	cachedDialogIdx int
	cachedPeer      peers.Peer
	prefetched      map[int]*tg.Message

	counter        *atomic.Int64
	skippedDeleted *atomic.Int64 // count of skipped deleted messages
	deletedIDs     []string      // IDs of deleted messages (format: "dialogID/messageID")
	elem           chan downloader.Elem
	err            error
}

func newIter(pool dcpool.Pool, manager *peers.Manager, dialog [][]*tmessage.Dialog,
	opts Options, delay time.Duration,
) (*iter, error) {
	tpl, err := template.New("dl").
		Funcs(tplfunc.FuncMap(tplfunc.All...)).
		Parse(opts.Template)
	if err != nil {
		return nil, errors.Wrap(err, "parse template")
	}

	dialogs := flatDialogs(dialog)
	// if msgs is empty, return error to avoid range out of index
	if len(dialogs) == 0 {
		return nil, errors.Errorf("you must specify at least one message")
	}

	includeMap := filterMap.NewExtensions(opts.Include)
	excludeMap := filterMap.NewExtensions(opts.Exclude)

	// to keep fingerprint stable
	sortDialogs(dialogs, opts.Desc)

	return &iter{
		pool:    pool,
		manager: manager,
		dialogs: dialogs,
		opts:    opts,
		include: includeMap,
		exclude: excludeMap,
		tpl:     tpl,
		delay:   delay,

		mu:                &sync.Mutex{},
		finished:          make(map[int]struct{}),
		fingerprint:       fingerprint(dialogs, opts.VideoQuality),
		seenAlbumMessages: make(map[albumMessageKey]struct{}),
		logicalPos:        0,
		dialogIndex:       0,
		messageIndex:      0,
		cachedDialogIdx:   -1,
		counter:           atomic.NewInt64(-1),
		skippedDeleted:    atomic.NewInt64(0),
		deletedIDs:        make([]string, 0),
		elem:              make(chan downloader.Elem, 10), // grouped message buffer
		err:               nil,
	}, nil
}

func (i *iter) Next(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		i.err = ctx.Err()
		return false
	default:
	}

	// if delay is set, sleep for a while for each iteration
	if i.delay > 0 && (i.dialogIndex+i.messageIndex) > 0 { // skip first delay
		if err := transport.Sleep(ctx, i.delay); err != nil {
			i.err = err
			return false
		}
	}

	if len(i.elem) > 0 { // there are messages(grouped) in channel that not processed
		return true
	}

	for {
		ok, skip := i.process(ctx)
		if skip {
			continue
		}

		return ok
	}
}

func (i *iter) process(ctx context.Context) (ret bool, skip bool) {
	i.mu.Lock()
	defer i.mu.Unlock()

	// end of iteration or error occurred
	if i.dialogIndex >= len(i.dialogs) || i.messageIndex >= len(i.dialogs[i.dialogIndex].Messages) || i.err != nil {
		return false, false
	}

	dlg := i.dialogs[i.dialogIndex]
	peer, msg := dlg.Peer, dlg.Messages[i.messageIndex]

	// Record current logical position before processing
	startLogicalPos := i.logicalPos
	curDialogIdx := i.dialogIndex
	curMsgIdx := i.messageIndex

	// Defer physical position increment
	defer func() {
		if i.messageIndex++; i.dialogIndex < len(i.dialogs) && i.messageIndex >= len(i.dialogs[i.dialogIndex].Messages) {
			i.dialogIndex++
			i.messageIndex = 0
		}
	}()

	// Fast path: skip messages already finished in a prior run without resolving
	// them via the Telegram API.
	//
	// Restricted to non-group mode: group mode advances logicalPos by the album
	// size, which is only known after fetching the message, so skipping here
	// would desync logicalPos from the saved progress.
	if !i.opts.Group {
		if _, ok := i.finished[startLogicalPos]; ok {
			i.logicalPos++
			return false, true
		}
	}

	from, message, err := i.resolveMessageLocked(ctx, curDialogIdx, dlg, curMsgIdx, startLogicalPos)
	if err != nil {
		if errors.Is(err, tutil.ErrMessageDeleted) {
			logctx.From(ctx).Info("Message may be deleted, skipping",
				zap.Int64("dialog_id", tutil.GetInputPeerID(peer)),
				zap.Int("message_id", msg),
			)
			i.skippedDeleted.Inc()
			i.deletedIDs = append(i.deletedIDs, fmt.Sprintf("%d/%d", tutil.GetInputPeerID(peer), msg))
			i.logicalPos++
			return false, true
		}
		i.err = err
		return false, false
	}

	if _, ok := message.GetGroupedID(); ok && i.opts.Group {
		return i.processGrouped(ctx, message, from, startLogicalPos)
	}

	// check if finished
	if _, ok := i.finished[startLogicalPos]; ok {
		i.logicalPos++ // increment logical position even if skipped
		return false, true
	}

	ret, skip = i.processSingle(ctx, message, from, startLogicalPos)
	i.logicalPos++ // increment logical position after processing
	return ret, skip
}

func (i *iter) resolveMessageLocked(
	ctx context.Context,
	dialogIdx int,
	dlg *tmessage.Dialog,
	msgIdx int,
	startLogicalPos int,
) (peers.Peer, *tg.Message, error) {
	if i.cachedPeer == nil || i.cachedDialogIdx != dialogIdx {
		var from peers.Peer
		if err := retryMetadata(ctx, i.pool, func() error {
			var rerr error
			from, rerr = i.manager.FromInputPeer(ctx, dlg.Peer)
			return rerr
		}); err != nil {
			return nil, nil, errors.Wrap(err, "resolve from input peer")
		}
		i.cachedDialogIdx = dialogIdx
		i.cachedPeer = from
		i.prefetched = make(map[int]*tg.Message)
	}

	msgID := dlg.Messages[msgIdx]
	if msg, cached := i.prefetched[msgID]; cached {
		delete(i.prefetched, msgID)
		if msg == nil {
			return nil, nil, fmt.Errorf("the message %d/%d: %w", tutil.GetInputPeerID(dlg.Peer), msgID, tutil.ErrMessageDeleted)
		}
		return i.cachedPeer, msg, nil
	}

	ids := collectBatchMessageIDs(dlg.Messages, msgIdx, startLogicalPos, i.finished, i.opts.Group, tutil.MaxMessagesBatchSize)
	var batch map[int]*tg.Message
	if err := retryMetadata(ctx, i.pool, func() error {
		var rerr error
		batch, rerr = tutil.GetMessagesBatch(ctx, i.pool.Default(ctx), dlg.Peer, ids)
		return rerr
	}); err != nil {
		return nil, nil, errors.Wrap(err, "resolve message batch")
	}

	for _, id := range ids {
		i.prefetched[id] = batch[id] // nil 表示缺失/已删除，避免同批重复查
	}

	msg := i.prefetched[msgID]
	delete(i.prefetched, msgID)
	if msg == nil {
		return nil, nil, fmt.Errorf("the message %d/%d: %w", tutil.GetInputPeerID(dlg.Peer), msgID, tutil.ErrMessageDeleted)
	}
	return i.cachedPeer, msg, nil
}

func collectBatchMessageIDs(
	messages []int,
	startIdx int,
	startLogicalPos int,
	finished map[int]struct{},
	group bool,
	limit int,
) []int {
	ids := make([]int, 0, min(limit, len(messages)-startIdx))
	for idx := startIdx; idx < len(messages) && len(ids) < limit; idx++ {
		if !group {
			pos := startLogicalPos + (idx - startIdx)
			if _, done := finished[pos]; done {
				continue
			}
		}
		ids = append(ids, messages[idx])
	}
	return ids
}

func (i *iter) processSingle(ctx context.Context, message *tg.Message, from peers.Peer, logicalPos int) (bool, bool) {
	item, ok := tmedia.GetMedia(message)
	if !ok {
		logctx.From(ctx).Warn("Message has no media",
			zap.Int64("dialog_id", from.ID()),
			zap.Int("message_id", message.ID),
		)

		return false, true
	}

	selected := i.media.selectMedia(message.Media, item)
	item = selected.Media

	// process include and exclude
	ext := filepath.Ext(item.Name)
	if len(i.include) > 0 && !i.include.Contains(ext) {
		return false, true
	}
	if i.exclude.Contains(ext) {
		return false, true
	}

	toName := bytes.Buffer{}
	err := i.tpl.Execute(&toName, &fileTemplate{
		DialogID:     from.ID(),
		MessageID:    message.ID,
		MessageDate:  int64(message.Date),
		FileName:     item.Name,
		FileCaption:  message.Message,
		FileSize:     utils.Byte.FormatBinaryBytes(item.Size),
		DownloadDate: time.Now().Unix(),
	})
	if err != nil {
		i.err = errors.Wrap(err, "execute template")
		return false, false
	}

	if i.opts.SkipSame {
		if stat, err := os.Stat(filepath.Join(i.opts.Dir, toName.String())); err == nil {
			if fsutil.GetNameWithoutExt(toName.String()) == fsutil.GetNameWithoutExt(stat.Name()) &&
				stat.Size() == item.Size {
				return false, true
			}
		}
	}

	filename := fmt.Sprintf("%s%s", toName.String(), tempExt)
	path := filepath.Join(i.opts.Dir, filename)

	i.elem <- &iterElem{
		id:         int(i.counter.Inc()),
		logicalPos: logicalPos,

		from:    from,
		fromMsg: message,
		file:    item,

		tmpPath: path,
		pool:    i.pool,
		media:   i.media,
		opts:    i.opts,
	}

	return true, false
}

func (i *iter) processGrouped(ctx context.Context, message *tg.Message, from peers.Peer, startLogicalPos int) (bool, bool) {
	var grouped []*tg.Message
	if err := retryMetadata(ctx, i.pool, func() error {
		var rerr error
		grouped, rerr = tutil.GetGroupedMessages(ctx, i.pool.Default(ctx), from.InputPeer(), message)
		return rerr
	}); err != nil {
		i.err = errors.Wrapf(err, "resolve grouped message %d/%d", from.ID(), message.ID)
		return false, false
	}

	hasValid := false

	peerID := from.TDLibPeerID()
	for idx, msg := range grouped {
		logicalPos := startLogicalPos + idx
		key := albumMessageKey{peerID: peerID, messageID: msg.ID}
		if _, seen := i.seenAlbumMessages[key]; seen {
			continue
		}
		// A previously finished member also counts as seen on resume.
		i.seenAlbumMessages[key] = struct{}{}

		// check if this grouped message is already finished
		if _, ok := i.finished[logicalPos]; ok {
			continue
		}

		ret, skip := i.processSingle(ctx, msg, from, logicalPos)

		// if processSingle encounters a fatal error (not just skip), propagate it
		if !ret && !skip {
			return false, false
		}

		if ret {
			hasValid = true
		}
	}

	// Keep the original positions for resume data, including duplicate members.
	i.logicalPos += len(grouped)

	return hasValid, !hasValid
}

func (i *iter) Value() downloader.Elem {
	return <-i.elem
}

func (i *iter) Err() error {
	return i.err
}

func (i *iter) SetFinished(finished map[int]struct{}) {
	i.mu.Lock()
	defer i.mu.Unlock()

	i.finished = finished
}

func (i *iter) Finished() map[int]struct{} {
	i.mu.Lock()
	defer i.mu.Unlock()

	return maps.Clone(i.finished)
}

func (i *iter) Fingerprint() string {
	return i.fingerprint
}

func (i *iter) Finish(id int) {
	i.mu.Lock()
	defer i.mu.Unlock()

	i.finished[id] = struct{}{}
}

func (i *iter) Total() int {
	i.mu.Lock()
	defer i.mu.Unlock()

	total := 0
	for _, m := range i.dialogs {
		total += len(m.Messages)
	}
	return total
}

func (i *iter) SkippedDeleted() int64 {
	return i.skippedDeleted.Load()
}

func (i *iter) DeletedIDs() []string {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.deletedIDs
}

func flatDialogs(dialogs [][]*tmessage.Dialog) []*tmessage.Dialog {
	res := make([]*tmessage.Dialog, 0)
	for _, d := range dialogs {
		if len(d) == 0 {
			continue
		}
		res = append(res, d...)
	}
	return res
}

func sortDialogs(dialogs []*tmessage.Dialog, desc bool) {
	sort.Slice(dialogs, func(i, j int) bool {
		return tutil.GetInputPeerID(dialogs[i].Peer) <
			tutil.GetInputPeerID(dialogs[j].Peer) // increasing order
	})

	for _, m := range dialogs {
		sort.Slice(m.Messages, func(i, j int) bool {
			if desc {
				return m.Messages[i] > m.Messages[j]
			}
			return m.Messages[i] < m.Messages[j]
		})
	}
}

func fingerprint(dialogs []*tmessage.Dialog, quality VideoQuality) string {
	endian := binary.BigEndian
	buf, b := &bytes.Buffer{}, make([]byte, 8)
	for _, m := range dialogs {
		endian.PutUint64(b, uint64(tutil.GetInputPeerID(m.Peer)))
		buf.Write(b)
		for _, msg := range m.Messages {
			endian.PutUint64(b, uint64(msg))
			buf.Write(b)
		}
	}

	id := fmt.Sprintf("%x", sha256.Sum256(buf.Bytes()))
	if quality == OriginalVideoQuality { // Keep checkpoints from before quality selection usable in original mode.
		return id
	}
	return id + "-video-" + quality.String()
}
