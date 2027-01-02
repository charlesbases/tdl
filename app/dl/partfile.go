package dl

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"sync"
	"time"

	"github.com/go-faster/errors"
	"go.uber.org/multierr"

	"github.com/iyear/tdl/core/downloader"
)

const (
	partMetaExt        = ".part"
	partMetaHeaderSize = 40
	partMetaVersion    = uint32(1)
	partFlushInterval  = 2 * time.Second
)

var partMetaMagic = [4]byte{'T', 'D', 'L', 'P'}

type partMeta struct {
	DialogID  int64
	MessageID int64
	FileSize  int64
	PartSize  int
}

func partMetaPath(tmpPath string) string {
	return tmpPath + partMetaExt
}

func removePartFiles(tmpPath string) {
	_ = os.Remove(tmpPath)
	_ = os.Remove(partMetaPath(tmpPath))
}

type partTarget struct {
	tmpFile *os.File
	state   *partBitmap

	closeOnce sync.Once
	closeErr  error
}

func openPartTarget(tmpPath string, meta partMeta, restart, preallocate bool) (*partTarget, error) {
	// 元数据未知大小或 0 字节文件直接覆盖创建，不写入分片位图文件。
	if meta.FileSize <= 0 || meta.PartSize <= 0 {
		_ = os.Remove(partMetaPath(tmpPath))
		f, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
		if err != nil {
			return nil, errors.Wrap(err, "create temp file")
		}
		return &partTarget{tmpFile: f}, nil
	}

	numChunks := int((meta.FileSize + int64(meta.PartSize) - 1) / int64(meta.PartSize))
	bitmapLen := (numChunks + 7) / 8
	metaPath := partMetaPath(tmpPath)

	if !restart {
		if resumed, ok := tryLoadPartBitmap(tmpPath, metaPath, meta, numChunks, bitmapLen); ok {
			tmpFile, err := os.OpenFile(tmpPath, os.O_RDWR, 0o644)
			if err == nil {
				partFile, perr := os.OpenFile(metaPath, os.O_RDWR|os.O_CREATE, 0o644)
				if perr == nil {
					resumed.file = partFile
					return &partTarget{tmpFile: tmpFile, state: resumed}, nil
				}
				_ = tmpFile.Close()
			}
		}
	}

	// 新任务、--restart 或既有 .part 校验失败时安全回退为从头创建。
	_ = os.Remove(metaPath)
	tmpFile, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, errors.Wrap(err, "create temp file")
	}

	if preallocate {
		if err := tmpFile.Truncate(meta.FileSize); err != nil {
			_ = tmpFile.Close()
			return nil, errors.Wrap(err, "preallocate temp file")
		}
	}

	partFile, err := os.OpenFile(metaPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		_ = tmpFile.Close()
		return nil, errors.Wrap(err, "create part state file")
	}

	state := newPartBitmap(partFile, meta, numChunks, bitmapLen)
	if err := state.writeHeaderNow(); err != nil {
		_ = partFile.Close()
		_ = tmpFile.Close()
		return nil, errors.Wrap(err, "init part state file")
	}

	return &partTarget{
		tmpFile: tmpFile,
		state:   state,
	}, nil
}

func (t *partTarget) WriteAt(p []byte, off int64) (int, error) {
	return t.tmpFile.WriteAt(p, off)
}

// ConcurrentWriterAt reports that underlying *os.File.WriteAt supports lock-free concurrent non-overlapping writes.
func (t *partTarget) ConcurrentWriterAt() bool {
	return true
}

func (t *partTarget) ChunkState() downloader.ChunkState {
	if t.state == nil {
		return nil
	}
	return t.state
}

func (t *partTarget) Close() error {
	t.closeOnce.Do(func() {
		if t.state != nil {
			multierr.AppendInto(&t.closeErr, t.state.Close())
		}
		multierr.AppendInto(&t.closeErr, t.tmpFile.Close())
	})
	return t.closeErr
}

type partBitmap struct {
	mu         sync.Mutex
	file       *os.File
	meta       partMeta
	numChunks  int
	buf        []byte // [0:40] header + [40:] bitmap
	downloaded int64
	dirty      bool
	lastFlush  time.Time
}

func newPartBitmap(file *os.File, meta partMeta, numChunks, bitmapLen int) *partBitmap {
	buf := make([]byte, partMetaHeaderSize+bitmapLen)
	copy(buf[0:4], partMetaMagic[:])
	binary.LittleEndian.PutUint32(buf[4:8], partMetaVersion)
	binary.LittleEndian.PutUint64(buf[8:16], uint64(meta.DialogID))
	binary.LittleEndian.PutUint64(buf[16:24], uint64(meta.MessageID))
	binary.LittleEndian.PutUint64(buf[24:32], uint64(meta.FileSize))
	binary.LittleEndian.PutUint32(buf[32:36], uint32(meta.PartSize))

	return &partBitmap{
		file:      file,
		meta:      meta,
		numChunks: numChunks,
		buf:       buf,
		lastFlush: time.Now(),
	}
}

func tryLoadPartBitmap(tmpPath, metaPath string, meta partMeta, numChunks, bitmapLen int) (*partBitmap, bool) {
	tmpStat, err := os.Stat(tmpPath)
	if err != nil || tmpStat.IsDir() || tmpStat.Size() > meta.FileSize {
		return nil, false
	}

	raw, err := os.ReadFile(metaPath)
	if err != nil || len(raw) != partMetaHeaderSize+bitmapLen {
		return nil, false
	}

	if [4]byte(raw[0:4]) != partMetaMagic ||
		binary.LittleEndian.Uint32(raw[4:8]) != partMetaVersion ||
		int64(binary.LittleEndian.Uint64(raw[8:16])) != meta.DialogID ||
		int64(binary.LittleEndian.Uint64(raw[16:24])) != meta.MessageID ||
		int64(binary.LittleEndian.Uint64(raw[24:32])) != meta.FileSize ||
		int(binary.LittleEndian.Uint32(raw[32:36])) != meta.PartSize {
		return nil, false
	}

	wantCRC := binary.LittleEndian.Uint32(raw[36:40])
	if computePartCRC(raw) != wantCRC {
		return nil, false
	}

	bitmap := raw[partMetaHeaderSize:]
	var (
		downloaded   int64
		highestBytes int64
	)
	for idx := range numChunks {
		if bitmap[idx/8]&(1<<uint(idx%8)) == 0 {
			continue
		}
		chunkEnd := min(int64(idx+1)*int64(meta.PartSize), meta.FileSize)
		chunkLen := chunkEnd - int64(idx)*int64(meta.PartSize)
		downloaded += chunkLen
		if chunkEnd > highestBytes {
			highestBytes = chunkEnd
		}
	}

	// 若 .tmp 被外部截断导致已标记分片超出实际文件长度，则不信任该位图。
	if tmpStat.Size() < highestBytes {
		return nil, false
	}

	return &partBitmap{
		meta:       meta,
		numChunks:  numChunks,
		buf:        raw,
		downloaded: downloaded,
		lastFlush:  time.Now(),
	}, true
}

func computePartCRC(buf []byte) uint32 {
	h := crc32.NewIEEE()
	_, _ = h.Write(buf[0:36])
	_, _ = h.Write(buf[partMetaHeaderSize:])
	return h.Sum32()
}

func (b *partBitmap) writeHeaderNow() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.dirty = true
	return b.flushLocked()
}

func (b *partBitmap) Has(index int) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if index < 0 || index >= b.numChunks {
		return false
	}
	return b.buf[partMetaHeaderSize+index/8]&(1<<uint(index%8)) != 0
}

func (b *partBitmap) MarkDone(index int, written int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if index < 0 || index >= b.numChunks {
		return nil
	}
	pos := partMetaHeaderSize + index/8
	mask := byte(1 << uint(index%8))
	if b.buf[pos]&mask != 0 {
		return nil
	}

	b.buf[pos] |= mask
	b.downloaded += written
	b.dirty = true

	if time.Since(b.lastFlush) >= partFlushInterval {
		return b.flushLocked()
	}
	return nil
}

func (b *partBitmap) Downloaded() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.downloaded
}

func (b *partBitmap) Flush() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.dirty {
		return nil
	}
	return b.flushLocked()
}

func (b *partBitmap) flushLocked() error {
	if b.file == nil {
		return nil
	}
	binary.LittleEndian.PutUint32(b.buf[36:40], computePartCRC(b.buf))
	if _, err := b.file.WriteAt(b.buf, 0); err != nil {
		return err
	}
	b.dirty = false
	b.lastFlush = time.Now()
	return nil
}

func (b *partBitmap) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	var err error
	if b.dirty {
		multierr.AppendInto(&err, b.flushLocked())
	}
	if b.file != nil {
		multierr.AppendInto(&err, b.file.Close())
		b.file = nil
	}
	return err
}
