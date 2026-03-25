package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

var counterFailed int64
var counterProcessed int64
var counteractiveWorker int64

func main() {
	ctx, cancel := context.WithCancel(context.Background())

	job := NewProduce("My paylaod", "hello-payload")
	var wg sync.WaitGroup

	wg.Add(5)
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
		<-sig
		fmt.Println("Cancel process called...")
		cancel()
	}()
	chanval := make(chan *Produce, 2000)
	go runServer(chanval)

	fmt.Println("Inital no of entry in queue", len(chanval))
	for i := 0; i < 5; i++ {
		//worker creation
		go ChannelWorker(i, chanval, &wg, ctx)
	}
	job.GeneratePayload(chanval, ctx)

	close(chanval)

	wg.Wait()
	time.Sleep(1 * time.Second)

}
