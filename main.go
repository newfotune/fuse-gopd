package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

type Root struct {
	fs.Inode
	block *SparseBlockFile
}

func (r *Root) OnAdd(ctx context.Context) {
	stable := fs.StableAttr{Mode: fuse.S_IFREG}
	iin := r.NewInode(ctx, r.block, stable)
	r.AddChild("block_device", iin, false)
}

func main() {
	// block := &NaiveBlockFile{
	// 	blocks: make([]Block, NumBlocks),
	// }

	pool := NewUploaderPool()
	stopCh := make(chan struct{})

	pool.Start(10, stopCh)

	block := NewSparseBlockFile()
	root := &Root{block: block}

	server, err := fs.Mount("mnt", root, &fs.Options{
		MountOptions: fuse.MountOptions{
			Debug: true,
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	log.Println("Mounted at ./mnt")

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigCh
		log.Println("Received shutdown signal, unmounting...")
		if err := server.Unmount(); err != nil {
			log.Printf("Unmount failed: %v", err)
		}
		close(stopCh)
	}()

	server.Wait()
	// 6. Block until all pending uploads are flushed to S3
	fmt.Println("Draining upload queue to S3...")
	pool.StopWait()
	fmt.Println("All data flushed. Goodbye!")
}

// fio --name=fuse_baseline \
//     --filename=mnt/block_device \
//     --direct=1 \
//     --ioengine=sync \
//     --rw=randrw \
//     --rwmixread=70 \
//     --bs=128k \
//     --size=32M \
//     --numjobs=8 \
//     --group_reporting
