package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

func ChannelWorker(i int, chanval chan *Produce, wg *sync.WaitGroup, ctx context.Context) {
	defer wg.Done()

	for entry := range chanval {
		select {
		case <-ctx.Done():
			fmt.Println("Closing worker Process")
			return
		case <-time.After(time.Duration(rand.IntN(3000) * int(time.Millisecond))):
			entry.Status = "Processing...."
			fmt.Println("Channel value entry is ", i, entry.Payload)
			entry.Status = "Done"

		}

	}

}
