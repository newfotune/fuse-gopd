package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Stores a pool of essentially empty []byte that would receive data to be uploaded to s3
var chunkPool = sync.Pool{
	New: func() any {
		b := make([]byte, CHUNK_SIZE)
		return &b
	},
}

type UploadJob struct {
	Inode      uint64
	ChunkIndex int64
	Data       *[]byte
}

// Buffered queue to store upload jobs
var uploadQueue = make(chan UploadJob, 100)

type UploaderPool struct {
	Store ObjectStore
	wg    sync.WaitGroup
}

func NewUploaderPool() *UploaderPool {
	store := NewMockS3("/tmp/mock-s3", time.Second/3)
	return &UploaderPool{
		Store: store,
	}
}

func (u *UploaderPool) Start(numWorkers int, stopCh <-chan struct{}) {
	go func() {
		<-stopCh
		close(uploadQueue)
	}()

	for range numWorkers {
		u.wg.Add(1)
		go func() {
			defer u.wg.Done()

			// range automatically safely exits when uploadQueue is closed AND drained
			for job := range uploadQueue {
				err := u.Store.PutBlock(context.Background(), job.Inode, job.ChunkIndex, *job.Data)
				if err != nil {
					// Blindly re-queuing creates a CPU busy-loop and potential deadlock if the channel is full.
					// We will handle explicit error recovery state machines in Lesson 5.
					// For now, drop and log.
					fmt.Println("Error uploading chunk")
				}

				sem.Release(int64(len(*job.Data)))

				// Always return to the pool to prevent memory leaks
				chunkPool.Put(job.Data)
			}

		}()
	}
}

func (u *UploaderPool) StopWait() {
	u.wg.Wait()
}

// fio --name=write_test \
//     --filename=mnt/block_device \
//     --rw=write \
//     --bs=4M \
//     --size=400M \
//     --numjobs=1 \
//     --direct=1 \
//     --fallocate=none
