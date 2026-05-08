package main

import (
	"context"
	"fmt"
	"os"
	"time"
)

type ObjectStore interface {
	PutBlock(ctx context.Context, inode uint64, chunkIndex int64, data []byte) error
	// We'll add GetBlock later when we optimize reads
}

type MockS3 struct {
	baseDir string
	latency time.Duration
}

func NewMockS3(dir string, latency time.Duration) *MockS3 {
	os.MkdirAll(dir, 0755)
	return &MockS3{baseDir: dir, latency: latency}
}

func (m *MockS3) PutBlock(ctx context.Context, inode uint64, chunkIndex int64, data []byte) error {
	// 1. Simulate network latency.
	// (Crucial: observe the context in case we need to cancel mid-flight!)
	select {
	case <-time.After(m.latency):
	case <-ctx.Done():
		return ctx.Err()
	}

	// 2. Write to local disk to verify
	filename := fmt.Sprintf("%s/inode_%d_chunk_%d.bin", m.baseDir, inode, chunkIndex)
	return os.WriteFile(filename, data, 0644)
}
