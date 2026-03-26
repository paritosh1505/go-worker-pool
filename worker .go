package main

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

func ChannelWorker(i int, chanval chan *Produce, wg *sync.WaitGroup, ctx context.Context) {
	defer wg.Done()
	for entry := range chanval {
		func(worker *Produce) {
			defer func() {
				if r := recover(); r != nil {
					atomic.AddInt64(&counterFailed, 1)
					worker.Status = "Failed"
				}
			}()
			worker.Status = "Processing...."
			select {
			case <-ctx.Done():
				fmt.Println("Closing worker Process")
				return
			default:
				atomic.AddInt64(&counteractiveWorker, 1)
				err := processCheck()
				if err != nil {
					atomic.AddInt64(&counterFailed, 1)
				} else {
					atomic.AddInt64(&counterProcessed, 1)
					entry.Status = "Done"
				}
				//atomic.AddInt64(&counteractiveWorker, -1)
				//fmt.Println("Channel value entry is ", i, entry.Payload)
				//		entry.Status = "Done"

			}
		}(entry)

	}

}

func processCheck() error {
	// generatins fake random time for work
	time.Sleep(time.Duration(rand.Intn(3000)) * time.Millisecond)
	if rand.Intn(10) < 4 {
		return fmt.Errorf("Error found") //40% of error
	}
	return nil
}
