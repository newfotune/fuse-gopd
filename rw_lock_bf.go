package main

import (
	"context"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sync/semaphore"
)

const (
	CHUNK_SIZE          = 1024 * 1024 * 4    // 4MB
	DISK_SIZE           = 1024 * 1024 * 1024 // 1GB
	IN_FLIGHT_MEM_LIMIT = 1024 * 1024 * 500  // 500M
)

var (
	sem = semaphore.NewWeighted(IN_FLIGHT_MEM_LIMIT)
)

type Chunk struct {
	data []byte
	mu   sync.RWMutex
	init sync.Once
}

type SparseBlockFile struct {
	fs.Inode
	chunks   sync.Map
	fileSize atomic.Int64
}

func NewSparseBlockFile() *SparseBlockFile {
	return &SparseBlockFile{
		chunks: sync.Map{},
	}
}

func (f *SparseBlockFile) Getattr(ctx context.Context,
	fh fs.FileHandle,
	out *fuse.AttrOut,
) syscall.Errno {
	out.Mode = fuse.S_IFREG | 0666
	out.Size = uint64(DISK_SIZE) // Tell fio the disk is 1GB so it doesn't O_CREAT
	out.Blksize = CHUNK_SIZE

	// Tell the OS how much physical RAM we are actually consuming!
	out.Blocks = uint64(f.fileSize.Load() / 512)
	return 0
}

func (f *SparseBlockFile) Setattr(
	ctx context.Context,
	fh fs.FileHandle,
	in *fuse.SetAttrIn,
	out *fuse.AttrOut,
) syscall.Errno {
	return f.Getattr(ctx, fh, out)
}

func (f *SparseBlockFile) Read(
	ctx context.Context,
	fh fs.FileHandle,
	dest []byte,
	off int64) (fuse.ReadResult, syscall.Errno) {
	if off >= DISK_SIZE {
		return fuse.ReadResultData(nil), 0
	}

	start := 0

	for start < len(dest) {

		chunkIndex := off / CHUNK_SIZE
		chunkOffset := off % CHUNK_SIZE

		// Calculate how much we can read in this chunk
		n := int(int64(CHUNK_SIZE) - chunkOffset)
		if n > len(dest)-start {
			n = len(dest) - start
		}

		// if this chunk doesn't exist return some type of error?
		// Can reads span multiple chunks? What happens if some chunks in the
		// reads are being written to?
		c, ok := f.chunks.Load(chunkIndex)
		if !ok {
			clear(dest[start : start+n])
		} else {
			chunk := c.(*Chunk)
			chunk.mu.RLock()

			if chunk.data != nil {
				copy(dest[start:start+n], chunk.data[chunkOffset:chunkOffset+int64(n)])
			} else {
				clear(dest[start : start+n])
			}

			chunk.mu.RUnlock()
		}

		off += int64(n)
		start += n
	}

	return fuse.ReadResultData(dest[:start]), 0
}

func (f *SparseBlockFile) getChunk(index int64) *Chunk {
	// 1. Fast path: try to load without allocating the shell
	if actual, ok := f.chunks.Load(index); ok {
		c := actual.(*Chunk)
		// Wait for initialization to finish if another thread is currently doing it
		// sync.Once handles this blocking automatically!
		c.init.Do(func() {})
		return c
	}

	// 2. Slow path: allocate empty shell and race to store it
	shell := &Chunk{}
	actual, _ := f.chunks.LoadOrStore(index, shell)
	c := actual.(*Chunk)

	// 3. The winner of the sync.Once actually allocates the 4MB
	c.init.Do(func() {
		c.data = make([]byte, CHUNK_SIZE)
	})

	return c
}

func (f *SparseBlockFile) Write(
	ctx context.Context,
	fh fs.FileHandle,
	data []byte, off int64) (uint32, syscall.Errno) {
	if off >= DISK_SIZE {
		return 0, syscall.ENOSPC
	}
	written := 0
	var newSize int64
	for len(data) > 0 {

		chunkIndex := off / CHUNK_SIZE
		chunkOffset := off % CHUNK_SIZE

		// Calculate how much we can write in this chunk
		n := int(int64(CHUNK_SIZE) - chunkOffset)
		if n > len(data) {
			n = len(data)
		}

		chunk := f.getChunk(chunkIndex)
		if err := sem.Acquire(ctx, int64(n)); err != nil {
			return 0, syscall.EINTR
		}
		chunk.mu.Lock()
		copy(chunk.data[chunkOffset:chunkOffset+int64(n)], data[:n])

		poolBuf := chunkPool.Get().(*[]byte)
		copy(*poolBuf, chunk.data)
		chunk.mu.Unlock()

		uploadQueue <- UploadJob{
			Inode:      1,
			ChunkIndex: chunkIndex,
			Data:       poolBuf,
		}

		off += int64(n)
		newSize = off
		data = data[n:]
		written += n
	}

	f.updateSize(int64(newSize))
	return uint32(written), 0
}

func (f *SparseBlockFile) Open(
	ctx context.Context,
	flags uint32) (fs.FileHandle, uint32, syscall.Errno) {
	return nil, 0, 0
}

// updateSize pushes the EOF marker forward safely.
func (f *SparseBlockFile) updateSize(newSize int64) {
	for {
		current := f.fileSize.Load()
		if newSize <= current {
			// Fast path: Our write was behind the current EOF.
			// No update needed.
			return
		}

		// Race to swap. If the value at `f.fileSize` is still `current`,
		// replace it with `newSize` and return true.
		if f.fileSize.CompareAndSwap(current, newSize) {
			return
		}

		// If CAS returns false, another thread modified fileSize in the nanoseconds
		// between our Load() and CompareAndSwap().
		// The loop simply restarts, loads the new current value, and evaluates again.
	}
}
