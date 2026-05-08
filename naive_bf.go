package main

import (
	"context"
	"sync"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

const naiveSize = 32 * 1024 * 1024 // 32MB
const BlockSize = 4096
const NumBlocks = naiveSize / BlockSize

type Block [BlockSize]byte

type NaiveBlockFile struct {
	fs.Inode
	mu     sync.Mutex
	blocks []Block
}

func (f *NaiveBlockFile) Getattr(
	ctx context.Context,
	fh fs.FileHandle,
	out *fuse.AttrOut,
) syscall.Errno {
	out.Mode = fuse.S_IFREG | 0666
	out.Size = uint64(len(f.blocks) * BlockSize)
	out.Blksize = BlockSize
	out.Blocks = uint64((len(f.blocks)*BlockSize + 511) / 512)
	return 0
}

func (f *NaiveBlockFile) Setattr(
	ctx context.Context,
	fh fs.FileHandle,
	in *fuse.SetAttrIn,
	out *fuse.AttrOut,
) syscall.Errno {
	// Ignore truncate for now.
	// This is a fixed-size block device simulator, not a normal resizable file.
	return f.Getattr(ctx, fh, out)
}

func (f *NaiveBlockFile) Read(
	ctx context.Context,
	fh fs.FileHandle,
	dest []byte,
	off int64) (fuse.ReadResult, syscall.Errno) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if off >= int64(naiveSize) {
		return fuse.ReadResultData(nil), 0
	}

	read := 0

	for read < len(dest) {
		blockIndex := off / BlockSize
		blockOffset := off % BlockSize

		block := &f.blocks[blockIndex]

		n := int(BlockSize - blockOffset)
		if n > len(dest)-read {
			n = len(dest) - read
		}

		copy(dest[read:read+n], block[blockOffset:blockOffset+int64(n)])

		off += int64(n)
		read += n

		if off >= int64(naiveSize) {
			break
		}
	}

	return fuse.ReadResultData(dest[:read]), 0
}

func (f *NaiveBlockFile) Write(ctx context.Context, fh fs.FileHandle, data []byte, off int64) (uint32, syscall.Errno) {

	f.mu.Lock()
	defer f.mu.Unlock()

	if off >= int64(naiveSize) {
		return 0, syscall.ENOSPC
	}

	written := 0

	for len(data) > 0 {
		blockIndex := off / BlockSize
		blockOffset := off % BlockSize

		block := &f.blocks[blockIndex]

		n := int(BlockSize - blockOffset)
		if n > len(data) {
			n = len(data)
		}

		copy(block[blockOffset:blockOffset+int64(n)], data[:n])

		data = data[n:]
		off += int64(n)
		written += n
	}

	return uint32(written), 0
}

func (f *NaiveBlockFile) Open(
	ctx context.Context,
	flags uint32,
) (fs.FileHandle, uint32, syscall.Errno) {
	return nil, 0, 0
}
