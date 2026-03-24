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
	chanval := make(chan *Produce, 6)
	for i := 0; i < 5; i++ {
		//worker creation
		go ChannelWorker(i, chanval, &wg, ctx)
	}
	job.GeneratePayload(chanval, ctx)

	close(chanval)

	wg.Wait()

	time.Sleep(1 * time.Second)

}

/*
func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go contextCheck(ctx)

	//handling Ctlr+c
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	<-sig
	fmt.Println("Cancel signal called")
	cancel()
	time.Sleep(1 * time.Second)
}
func contextCheck(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			fmt.Println("gracefully shutdown")
		default:
			fmt.Println("working.....")
			time.Sleep(1 * time.Second)
		}
	}

}*/
