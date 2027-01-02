package dl

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram/peers"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/stretchr/testify/require"

	"github.com/iyear/tdl/core/dcpool"
	"github.com/iyear/tdl/core/downloader"
	"github.com/iyear/tdl/core/tmedia"
	"github.com/iyear/tdl/core/util/tutil"
	"github.com/iyear/tdl/pkg/prog"
	"github.com/iyear/tdl/pkg/tmessage"
)

func TestPartTargetResumeCorruptAndRestart(t *testing.T) {
	const partSize = 4096
	dir := t.TempDir()
	tmpPath := filepath.Join(dir, "video.mp4.tmp")
	meta := partMeta{DialogID: 100, MessageID: 200, FileSize: partSize*3 + 512, PartSize: partSize}

	chunk0 := bytes.Repeat([]byte{'A'}, partSize)
	chunk2 := bytes.Repeat([]byte{'C'}, partSize)

	target, err := openPartTarget(tmpPath, meta, false, false)
	require.NoError(t, err)
	_, err = target.WriteAt(chunk0, 0)
	require.NoError(t, err)
	require.NoError(t, target.ChunkState().MarkDone(0, int64(len(chunk0))))
	_, err = target.WriteAt(chunk2, 2*partSize)
	require.NoError(t, err)
	require.NoError(t, target.ChunkState().MarkDone(2, int64(len(chunk2))))
	require.NoError(t, target.Close())

	// 正常续传：恢复分片 0 与 2，不重复下载。
	resumed, err := openPartTarget(tmpPath, meta, false, false)
	require.NoError(t, err)
	require.True(t, resumed.ChunkState().Has(0))
	require.False(t, resumed.ChunkState().Has(1))
	require.True(t, resumed.ChunkState().Has(2))
	require.Equal(t, int64(2*partSize), resumed.ChunkState().Downloaded())
	require.NoError(t, resumed.Close())

	// .tmp.part 损坏（CRC 校验失败）时回退为干净重下。
	raw, err := os.ReadFile(partMetaPath(tmpPath))
	require.NoError(t, err)
	raw[len(raw)-1] ^= 0xff
	require.NoError(t, os.WriteFile(partMetaPath(tmpPath), raw, 0o644))

	recovered, err := openPartTarget(tmpPath, meta, false, false)
	require.NoError(t, err)
	require.Equal(t, int64(0), recovered.ChunkState().Downloaded())
	require.False(t, recovered.ChunkState().Has(0))
	require.NoError(t, recovered.Close())

	// --restart 强制从 0 重下。
	t2, err := openPartTarget(tmpPath, meta, false, false)
	require.NoError(t, err)
	_, err = t2.WriteAt(chunk0, 0)
	require.NoError(t, err)
	require.NoError(t, t2.ChunkState().MarkDone(0, int64(len(chunk0))))
	require.NoError(t, t2.Close())

	restarted, err := openPartTarget(tmpPath, meta, true, false)
	require.NoError(t, err)
	require.Equal(t, int64(0), restarted.ChunkState().Downloaded())
	require.False(t, restarted.ChunkState().Has(0))
	require.NoError(t, restarted.Close())
}

type dlTestPool struct {
	dcpool.Pool
	client         *tg.Client
	onResetDefault func() bool
}

func (p dlTestPool) FileClient(context.Context, int) *tg.Client  { return p.client }
func (p dlTestPool) FileTakeout(context.Context, int) *tg.Client { return p.client }
func (p dlTestPool) Default(context.Context) *tg.Client          { return p.client }
func (p dlTestPool) ResetDC(int) bool                            { return false }
func (p dlTestPool) ResetFileDC(int) bool                        { return false }
func (p dlTestPool) ResetMetadataDC(int) bool                    { return false }
func (p dlTestPool) ResetDefault() bool {
	if p.onResetDefault != nil {
		return p.onResetDefault()
	}
	return false
}

type dlTestInvoker func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error)

func (f dlTestInvoker) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	req, ok := input.(*tg.UploadGetFileRequest)
	if !ok {
		return fmt.Errorf("unexpected RPC %T", input)
	}
	res, err := f(ctx, req)
	if err != nil {
		return err
	}
	box, ok := output.(*tg.UploadFileBox)
	if !ok {
		return fmt.Errorf("unexpected output decoder %T", output)
	}
	box.File = res
	return nil
}

type singleElemIter struct {
	elem downloader.Elem
	sent bool
}

func (s *singleElemIter) Next(ctx context.Context) bool {
	if ctx.Err() != nil || s.sent {
		return false
	}
	s.sent = true
	return true
}

func (s *singleElemIter) Value() downloader.Elem { return s.elem }
func (s *singleElemIter) Err() error             { return nil }

func newTestIterAndElem(t *testing.T, dir, name string, payloadSize int64, opts Options) (*iter, *iterElem) {
	t.Helper()

	manager := &peers.Manager{}
	from := manager.Chat(&tg.Chat{ID: 1957835403, Title: "TestChannel"})
	msg := &tg.Message{ID: 2773}
	opts.Dir = dir
	if opts.Template == "" {
		opts.Template = "{{ .FileName }}"
	}

	it, err := newIter(nil, manager, [][]*tmessage.Dialog{{{
		Peer: from.InputPeer(), Messages: []int{msg.ID},
	}}}, opts, 0)
	require.NoError(t, err)

	elem := &iterElem{
		id:         0,
		logicalPos: 0,
		from:       from,
		fromMsg:    msg,
		file: &tmedia.Media{
			InputFileLoc: &tg.InputDocumentFileLocation{ID: 999},
			Name:         name,
			Size:         payloadSize,
			DC:           5,
		},
		tmpPath: filepath.Join(dir, name+tempExt),
		opts:    opts,
	}
	return it, elem
}

func TestEndToEndResumeAcrossCancelAndRetry(t *testing.T) {
	const partSize = 4096
	payload := make([]byte, partSize*6+777)
	for i := range payload {
		payload[i] = byte((i*13 + 7) & 0xff)
	}
	dir := t.TempDir()

	// 第一轮：下载前 2 个分片后取消，验证 .tmp 与 .tmp.part 被保留且 prog.Wait 正常退出。
	ctx1, cancel1 := context.WithCancel(context.Background())
	var run1Mu sync.Mutex
	run1Served := make(map[int64]int)

	inv1 := dlTestInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
		run1Mu.Lock()
		run1Served[req.Offset]++
		run1Mu.Unlock()

		if req.Offset >= 2*partSize {
			cancel1()
			return nil, context.Canceled
		}
		end := min(int(req.Offset)+req.Limit, len(payload))
		return &tg.UploadFile{Bytes: append([]byte(nil), payload[req.Offset:end]...)}, nil
	})

	it1, elem1 := newTestIterAndElem(t, dir, "movie.mp4", int64(len(payload)), Options{})
	writer1 := prog.New(func(v int64) string { return fmt.Sprintf("%dB", v) })
	writer1.SetOutputWriter(io.Discard)
	ph1 := newProgress(writer1, prog.NewPinned(writer1), it1, Options{Dir: dir})

	prog.Start(writer1)
	err := downloader.New(downloader.Options{
		Pool:     dlTestPool{client: tg.NewClient(inv1)},
		Threads:  1,
		Iter:     &singleElemIter{elem: elem1},
		Progress: ph1,
		PartSize: partSize,
	}).Download(ctx1, 1)
	prog.Wait(ctx1, writer1)

	require.ErrorIs(t, err, context.Canceled)
	require.FileExists(t, filepath.Join(dir, "movie.mp4.tmp"))
	require.FileExists(t, filepath.Join(dir, "movie.mp4.tmp.part"))
	require.NoFileExists(t, filepath.Join(dir, "movie.mp4"))

	// 第二轮：从磁盘续传，跳过前 2 个已完成分片，并在第 3 分片模拟瞬态报错后自动重试成功。
	var run2Mu sync.Mutex
	run2Served := make(map[int64]int)
	inv2 := dlTestInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
		run2Mu.Lock()
		run2Served[req.Offset]++
		n := run2Served[req.Offset]
		run2Mu.Unlock()

		if req.Offset == 3*partSize && n == 1 {
			return nil, tgerr.New(400, "CONNECTION_LAYER_INVALID")
		}
		end := min(int(req.Offset)+req.Limit, len(payload))
		return &tg.UploadFile{Bytes: append([]byte(nil), payload[req.Offset:end]...)}, nil
	})

	it2, elem2 := newTestIterAndElem(t, dir, "movie.mp4", int64(len(payload)), Options{})
	writer2 := prog.New(func(v int64) string { return fmt.Sprintf("%dB", v) })
	writer2.SetOutputWriter(io.Discard)
	ph2 := newProgress(writer2, prog.NewPinned(writer2), it2, Options{Dir: dir})

	prog.Start(writer2)
	err = downloader.New(downloader.Options{
		Pool:       dlTestPool{client: tg.NewClient(inv2)},
		Threads:    2,
		Iter:       &singleElemIter{elem: elem2},
		Progress:   ph2,
		PartSize:   partSize,
		MinBackoff: 5 * time.Millisecond,
		MaxBackoff: 15 * time.Millisecond,
	}).Download(context.Background(), 1)
	prog.Wait(context.Background(), writer2)

	require.NoError(t, err)
	require.Equal(t, 0, run2Served[0], "resumed chunk 0 must not be re-downloaded")
	require.Equal(t, 0, run2Served[partSize], "resumed chunk 1 must not be re-downloaded")
	require.Equal(t, 2, run2Served[3*partSize], "failed chunk 3 must be retried")

	require.NoFileExists(t, filepath.Join(dir, "movie.mp4.tmp"))
	require.NoFileExists(t, filepath.Join(dir, "movie.mp4.tmp.part"))
	finalBytes, rerr := os.ReadFile(filepath.Join(dir, "movie.mp4"))
	require.NoError(t, rerr)
	require.True(t, bytes.Equal(payload, finalBytes))
	_, finished := it2.Finished()[0]
	require.True(t, finished)
}

func TestProgressStallVisibilityZeroByteAndPermanentFailure(t *testing.T) {
	dir := t.TempDir()
	it, elem := newTestIterAndElem(t, dir, "clip.mp4", 1024*1024, Options{})

	writer := prog.New(func(v int64) string { return fmt.Sprintf("%dB", v) })
	writer.SetOutputWriter(io.Discard)
	pinned := prog.NewPinned(writer)
	ph := newProgress(writer, pinned, it, Options{Dir: dir})
	ph.stallThreshold = 5 * time.Second

	ph.OnAdd(elem)
	ph.mu.Lock()
	entry := ph.entries[elem.id]
	entry.lastProgressAt = time.Now().Add(-75 * time.Second)
	ph.mu.Unlock()

	ph.OnRetry(elem, downloader.RetryState{
		Attempt:      3,
		TotalRetries: 3,
		Err:          tgerr.New(400, "CONNECTION_LAYER_INVALID"),
		NextRetryIn:  8 * time.Second,
		StalledSince: time.Now().Add(-75 * time.Second),
	})

	msg := entry.tracker.Message
	require.Contains(t, msg, "[stalled 1m15s, retry #3]")
	// 确认带卡顿前缀的进度行仍兼容 telegram.py 的 TRACKER_LINE_RE 路径解析。
	trackerLineRe := regexp.MustCompile(`^.*\((-?\d+)\):(\d+)\s*->\s*(.+?)\s+\.\.\.\s+(?:(?P<pct>\d+(?:\.\d+)?)%|done!|failed!)(?P<tail>.*)$`)
	matches := trackerLineRe.FindStringSubmatch(msg + " ... 12.5% [128 KB in 1m15s; 1.7 KB/s]")
	require.NotNil(t, matches)
	require.Equal(t, "1957835403", matches[1])
	require.Equal(t, "2773", matches[2])
	require.Equal(t, filepath.Join(dir, "clip.mp4"), matches[3])

	// 恢复写入后，卡顿前缀应立即清除。
	ph.OnDownload(elem, downloader.ProgressState{Downloaded: 4096, Total: 1024 * 1024})
	require.Equal(t, entry.baseMessage, entry.tracker.Message)

	// 永久失败应清理临时文件、标记 errored 且不误重命名或标记 finished。
	require.NoError(t, os.WriteFile(elem.tmpPath, []byte("partial"), 0o644))
	require.NoError(t, os.WriteFile(partMetaPath(elem.tmpPath), []byte("meta"), 0o644))
	ph.OnDone(elem, tgerr.New(400, "FILE_ID_INVALID"))
	require.True(t, entry.tracker.IsErrored())
	require.NoFileExists(t, elem.tmpPath)
	require.NoFileExists(t, partMetaPath(elem.tmpPath))
	require.NoFileExists(t, filepath.Join(dir, "clip.mp4"))
	require.Empty(t, it.Finished())

	// 0 字节文件完成后应正常标记 done 并让 prog.Wait 退出不卡死，且监控协程无泄漏。
	runtime.GC()
	baseline := runtime.NumGoroutine()

	itZero, elemZero := newTestIterAndElem(t, dir, "empty.bin", 0, Options{})
	writerZero := prog.New(func(v int64) string { return fmt.Sprintf("%dB", v) })
	writerZero.SetOutputWriter(io.Discard)
	phZero := newProgress(writerZero, prog.NewPinned(writerZero), itZero, Options{Dir: dir})
	monCtx, cancelMon := context.WithCancel(context.Background())
	waitMon := phZero.StartMonitor(monCtx)

	prog.Start(writerZero)
	err := downloader.New(downloader.Options{
		Pool: dlTestPool{client: tg.NewClient(dlTestInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
			return &tg.UploadFile{Bytes: nil}, nil
		}))},
		Threads:  1,
		Iter:     &singleElemIter{elem: elemZero},
		Progress: phZero,
	}).Download(context.Background(), 1)
	cancelMon()
	waitMon()
	prog.Wait(context.Background(), writerZero)

	require.NoError(t, err)
	require.FileExists(t, filepath.Join(dir, "empty.bin"))
	require.Eventually(t, func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseline+1
	}, time.Second, 20*time.Millisecond, "progress monitor or renderer leaked goroutines")
}

func TestWaitCancelsRenderWithoutLeak(t *testing.T) {
	runtime.GC()
	baseline := runtime.NumGoroutine()

	writer := prog.New(func(v int64) string { return fmt.Sprintf("%dB", v) })
	writer.SetOutputWriter(io.Discard)
	_ = prog.AppendTracker(writer, func(v int64) string { return fmt.Sprintf("%dB", v) }, "active", 100)

	prog.Start(writer)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	prog.Wait(ctx, writer)

	require.False(t, writer.IsRenderInProgress())
	require.Eventually(t, func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= baseline+1
	}, time.Second, 20*time.Millisecond, "prog.Wait leaked Render goroutine on cancel")
}

func TestRetryMetadataTransientAndPermanent(t *testing.T) {
	origMin, origMax := metadataMinBackoff, metadataMaxBackoff
	metadataMinBackoff = 5 * time.Millisecond
	metadataMaxBackoff = 15 * time.Millisecond
	t.Cleanup(func() {
		metadataMinBackoff = origMin
		metadataMaxBackoff = origMax
	})

	t.Run("transient errors retry and reset default on attempt 2", func(t *testing.T) {
		var attempts, resets int
		p := dlTestPool{
			onResetDefault: func() bool {
				resets++
				return true
			},
		}
		err := retryMetadata(context.Background(), p, func() error {
			attempts++
			switch attempts {
			case 1:
				return io.EOF
			case 2:
				return tgerr.New(400, "CONNECTION_LAYER_INVALID")
			default:
				return nil
			}
		})
		require.NoError(t, err)
		require.Equal(t, 3, attempts)
		require.Equal(t, 1, resets)
	})

	t.Run("deadline exceeded resets default immediately", func(t *testing.T) {
		var attempts, resets int
		p := dlTestPool{
			onResetDefault: func() bool {
				resets++
				return true
			},
		}
		err := retryMetadata(context.Background(), p, func() error {
			attempts++
			if attempts == 1 {
				return context.DeadlineExceeded
			}
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, 2, attempts)
		require.Equal(t, 1, resets)
	})

	t.Run("permanent and local errors fail fast", func(t *testing.T) {
		cases := []error{
			tutil.ErrMessageDeleted,
			tgerr.New(400, "CHANNEL_PRIVATE"),
			fmt.Errorf("invalid message link"),
		}
		for _, targetErr := range cases {
			var attempts, resets int
			p := dlTestPool{
				onResetDefault: func() bool {
					resets++
					return true
				},
			}
			err := retryMetadata(context.Background(), p, func() error {
				attempts++
				return targetErr
			})
			require.ErrorIs(t, err, targetErr)
			require.Equal(t, 1, attempts)
			require.Equal(t, 0, resets)
		}
	})
}

func TestDonePostKeepsPartOnFailureAndTruncatesTail(t *testing.T) {
	dir := t.TempDir()
	const expectedSize = 4096

	// 1) .tmp 小于预期大小时拒绝重命名，保留 .tmp 与 .tmp.part，并递增 Failed 计数。
	it1, elem1 := newTestIterAndElem(t, dir, "short.mp4", expectedSize, Options{})
	writer1 := prog.New(func(v int64) string { return fmt.Sprintf("%dB", v) })
	writer1.SetOutputWriter(io.Discard)
	ph1 := newProgress(writer1, prog.NewPinned(writer1), it1, Options{Dir: dir})
	ph1.OnAdd(elem1)

	require.NoError(t, os.WriteFile(elem1.tmpPath, bytes.Repeat([]byte{'A'}, 512), 0o644))
	require.NoError(t, os.WriteFile(partMetaPath(elem1.tmpPath), []byte("meta"), 0o644))
	ph1.OnDone(elem1, nil)

	require.Equal(t, int64(1), ph1.Failed())
	require.FileExists(t, elem1.tmpPath)
	require.FileExists(t, partMetaPath(elem1.tmpPath))
	require.NoFileExists(t, filepath.Join(dir, "short.mp4"))
	require.Empty(t, it1.Finished())

	// 2) 目标路径被占用导致重命名失败时，同样保留 .tmp.part，不丢失已下分片位图。
	it2, elem2 := newTestIterAndElem(t, dir, "blocked.mp4", expectedSize, Options{})
	writer2 := prog.New(func(v int64) string { return fmt.Sprintf("%dB", v) })
	writer2.SetOutputWriter(io.Discard)
	ph2 := newProgress(writer2, prog.NewPinned(writer2), it2, Options{Dir: dir})
	ph2.OnAdd(elem2)

	require.NoError(t, os.Mkdir(filepath.Join(dir, "blocked.mp4"), 0o755))
	require.NoError(t, os.WriteFile(elem2.tmpPath, bytes.Repeat([]byte{'B'}, expectedSize), 0o644))
	require.NoError(t, os.WriteFile(partMetaPath(elem2.tmpPath), []byte("meta"), 0o644))
	ph2.OnDone(elem2, nil)

	require.Equal(t, int64(1), ph2.Failed())
	require.FileExists(t, partMetaPath(elem2.tmpPath))
	require.Empty(t, it2.Finished())

	// 3) .tmp 超过预期大小时截断尾字节并成功落盘，随后清理 .tmp.part。
	it3, elem3 := newTestIterAndElem(t, dir, "trimmed.mp4", expectedSize, Options{})
	writer3 := prog.New(func(v int64) string { return fmt.Sprintf("%dB", v) })
	writer3.SetOutputWriter(io.Discard)
	ph3 := newProgress(writer3, prog.NewPinned(writer3), it3, Options{Dir: dir})
	ph3.OnAdd(elem3)

	payload := bytes.Repeat([]byte{'C'}, expectedSize)
	oversized := append(append([]byte(nil), payload...), bytes.Repeat([]byte{'X'}, 512)...)
	require.NoError(t, os.WriteFile(elem3.tmpPath, oversized, 0o644))
	require.NoError(t, os.WriteFile(partMetaPath(elem3.tmpPath), []byte("meta"), 0o644))
	ph3.OnDone(elem3, nil)

	require.Equal(t, int64(0), ph3.Failed())
	require.NoFileExists(t, elem3.tmpPath)
	require.NoFileExists(t, partMetaPath(elem3.tmpPath))
	got, err := os.ReadFile(filepath.Join(dir, "trimmed.mp4"))
	require.NoError(t, err)
	require.True(t, bytes.Equal(payload, got))
	_, finished := it3.Finished()[elem3.logicalPos]
	require.True(t, finished)
}

func TestPartTargetPreallocateSetsFullSizeOnCreate(t *testing.T) {
	const fileSize = int64(4096*3 + 512)
	dir := t.TempDir()

	// 默认不预分配：新建 .tmp 大小为 0。
	noPrePath := filepath.Join(dir, "nopre.mp4.tmp")
	t1, err := openPartTarget(noPrePath, partMeta{DialogID: 1, MessageID: 1, FileSize: fileSize, PartSize: 4096}, false, false)
	require.NoError(t, err)
	stat1, err := os.Stat(noPrePath)
	require.NoError(t, err)
	require.Equal(t, int64(0), stat1.Size())
	require.NoError(t, t1.Close())

	// 显式开启预分配：新建 .tmp 立即分配为完整目标长度。
	prePath := filepath.Join(dir, "pre.mp4.tmp")
	t2, err := openPartTarget(prePath, partMeta{DialogID: 1, MessageID: 2, FileSize: fileSize, PartSize: 4096}, false, true)
	require.NoError(t, err)
	stat2, err := os.Stat(prePath)
	require.NoError(t, err)
	require.Equal(t, fileSize, stat2.Size())
	require.NoError(t, t2.Close())
}

type batchCountingInvoker struct {
	chat       *tg.Chat
	messages   map[int]*tg.Message
	chatCalls  atomic.Int32
	batchCalls atomic.Int32
}

func (b *batchCountingInvoker) Invoke(_ context.Context, input bin.Encoder, output bin.Decoder) error {
	var result bin.Encoder
	switch req := input.(type) {
	case *tg.MessagesGetChatsRequest:
		b.chatCalls.Add(1)
		result = &tg.MessagesChats{Chats: []tg.ChatClass{b.chat}}
	case *tg.MessagesGetMessagesRequest:
		b.batchCalls.Add(1)
		res := &tg.MessagesMessages{Chats: []tg.ChatClass{b.chat}}
		for _, idClass := range req.ID {
			if idObj, ok := idClass.(*tg.InputMessageID); ok {
				if m, exists := b.messages[idObj.ID]; exists {
					res.Messages = append(res.Messages, m)
				} else {
					res.Messages = append(res.Messages, &tg.MessageEmpty{ID: idObj.ID})
				}
			}
		}
		result = res
	default:
		return fmt.Errorf("unexpected RPC %T", input)
	}
	var buf bin.Buffer
	if err := result.Encode(&buf); err != nil {
		return err
	}
	return output.Decode(&buf)
}

func TestIterBatchPrefetchAndPeerReuse(t *testing.T) {
	chat := &tg.Chat{ID: 77, Title: "BatchChat", Photo: &tg.ChatPhotoEmpty{}}
	peer := &tg.InputPeerChat{ChatID: chat.ID}

	msgs := make(map[int]*tg.Message)
	for _, id := range []int{10, 11, 13, 14} { // 12 缺失（模拟已删除）
		msgs[id] = &tg.Message{
			ID:     id,
			PeerID: &tg.PeerChat{ChatID: chat.ID},
			Media: &tg.MessageMediaDocument{Document: &tg.Document{
				ID: int64(id), MimeType: "video/mp4", Size: 100,
				Attributes: []tg.DocumentAttributeClass{&tg.DocumentAttributeFilename{FileName: fmt.Sprintf("%d.mp4", id)}},
			}},
		}
	}

	inv := &batchCountingInvoker{chat: chat, messages: msgs}
	api := tg.NewClient(inv)
	it, err := newIter(dlTestPool{client: api}, peers.Options{}.Build(api),
		[][]*tmessage.Dialog{{{Peer: peer, Messages: []int{10, 11, 12, 13, 14}}}},
		Options{Dir: t.TempDir(), Template: "{{ .FileName }}"}, 0)
	require.NoError(t, err)

	var gotIDs []int
	for it.Next(context.Background()) {
		elem := it.Value().(*iterElem)
		gotIDs = append(gotIDs, elem.fromMsg.ID)
	}
	require.NoError(t, it.Err())
	require.Equal(t, []int{10, 11, 13, 14}, gotIDs)
	require.Equal(t, int64(1), it.SkippedDeleted())
	require.Equal(t, int32(1), inv.chatCalls.Load(), "same dialog must resolve peer only once")
	require.Equal(t, int32(1), inv.batchCalls.Load(), "5 messages in one dialog must be prefetched in 1 batch RPC")
}

func TestJSONProgressEndToEndNDJSON(t *testing.T) {
	const partSize = 4096
	payload := bytes.Repeat([]byte("abcd"), partSize/2) // 8192 bytes = 2 chunks
	dir := t.TempDir()

	var attempts atomic.Int32
	inv := dlTestInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
		if req.Offset == partSize && attempts.Add(1) == 1 {
			return nil, io.EOF
		}
		end := min(int(req.Offset)+req.Limit, len(payload))
		return &tg.UploadFile{Bytes: append([]byte(nil), payload[req.Offset:end]...)}, nil
	})

	it, elem := newTestIterAndElem(t, dir, "stream.mp4", int64(len(payload)), Options{Format: FormatJSON})
	var buf bytes.Buffer
	jp := newJSONProgress(&buf, it, Options{Dir: dir, Format: FormatJSON})

	jp.EmitStart(1, 0)
	err := downloader.New(downloader.Options{
		Pool:       dlTestPool{client: tg.NewClient(inv)},
		Threads:    1,
		Iter:       &singleElemIter{elem: elem},
		Progress:   jp,
		PartSize:   partSize,
		MinBackoff: 5 * time.Millisecond,
		MaxBackoff: 15 * time.Millisecond,
	}).Download(context.Background(), 1)
	require.NoError(t, err)
	jp.EmitSummary(1, len(it.Finished()), jp.Failed(), it.SkippedDeleted())

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	require.GreaterOrEqual(t, len(lines), 5)

	seenEvents := make(map[string]int)
	for _, line := range lines {
		var ev jsonEvent
		require.NoError(t, json.Unmarshal([]byte(line), &ev))
		seenEvents[ev.Event]++
	}
	require.Equal(t, 1, seenEvents["start"])
	require.Equal(t, 1, seenEvents["add"])
	require.GreaterOrEqual(t, seenEvents["progress"], 2)
	require.Equal(t, 1, seenEvents["retry"])
	require.Equal(t, 1, seenEvents["done"])
	require.Equal(t, 1, seenEvents["summary"])

	finalData, err := os.ReadFile(filepath.Join(dir, "stream.mp4"))
	require.NoError(t, err)
	require.Equal(t, payload, finalData)

	// 验证单文件断点续传的初始进度事件带 resume=true，后续新分片带 resume=false。
	resumeDir := t.TempDir()
	itR, elemR := newTestIterAndElem(t, resumeDir, "partial.mp4", int64(len(payload)), Options{Format: FormatJSON})
	pt, err := openPartTarget(elemR.tmpPath, partMeta{DialogID: elemR.from.ID(), MessageID: int64(elemR.fromMsg.ID), FileSize: int64(len(payload)), PartSize: partSize}, false, false)
	require.NoError(t, err)
	_, err = pt.WriteAt(payload[:partSize], 0)
	require.NoError(t, err)
	require.NoError(t, pt.ChunkState().MarkDone(0, partSize))
	require.NoError(t, pt.Close())

	var rbuf bytes.Buffer
	jpR := newJSONProgress(&rbuf, itR, Options{Dir: resumeDir, Format: FormatJSON})
	err = downloader.New(downloader.Options{
		Pool: dlTestPool{client: tg.NewClient(dlTestInvoker(func(ctx context.Context, req *tg.UploadGetFileRequest) (tg.UploadFileClass, error) {
			end := min(int(req.Offset)+req.Limit, len(payload))
			return &tg.UploadFile{Bytes: append([]byte(nil), payload[req.Offset:end]...)}, nil
		}))},
		Threads:  1,
		Iter:     &singleElemIter{elem: elemR},
		Progress: jpR,
		PartSize: partSize,
	}).Download(context.Background(), 1)
	require.NoError(t, err)

	var progEvents []jsonEvent
	for _, line := range strings.Split(strings.TrimSpace(rbuf.String()), "\n") {
		var ev jsonEvent
		require.NoError(t, json.Unmarshal([]byte(line), &ev))
		if ev.Event == "progress" {
			progEvents = append(progEvents, ev)
		}
	}
	require.Len(t, progEvents, 2)
	require.True(t, progEvents[0].Resume, "initial resumed baseline must carry resume=true")
	require.Equal(t, int64(partSize), progEvents[0].Downloaded)
	require.False(t, progEvents[1].Resume, "newly downloaded chunk must carry resume=false")
	require.Equal(t, int64(len(payload)), progEvents[1].Downloaded)
}
