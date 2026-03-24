package main

import (
	"context"
	"fmt"
	"strconv"
	"time"
)

type Produce struct {
	Id          int
	PayloadType string
	Payload     string
	Status      string
}

func NewProduce(payloadtype string, payload string) *Produce {
	return &Produce{
		PayloadType: payloadtype,
		Payload:     payload,
	}
}

func (p *Produce) GeneratePayload(chanval chan *Produce, ctx context.Context) {
	for i := 0; i < 100; i++ {
		//job creation
		newJob := &Produce{
			Id:          i,
			PayloadType: p.PayloadType,
			Payload:     p.Payload + strconv.Itoa(i),
			Status:      "Not started",
		}

		ok := TryJobWhenQueueFull(chanval, newJob, ctx)
		if !ok {
			fmt.Println("Job id ", i, "is rejected and it wil not be processed again")
			newJob.Status = "Failed"
			return
		}

	}
}

func TryJobWhenQueueFull(p chan *Produce, newJob *Produce, ctx context.Context) bool {
	tickerval := time.NewTicker(100 * time.Millisecond)
	timeout := time.After(1 * time.Second)
	retries := 0
	defer tickerval.Stop()
	for {
		select {
		case p <- newJob:
			return true
		case <-tickerval.C:
			retries = retries + 1
			fmt.Println("No of time retry happen=>", retries)
		case <-timeout:
			return false
		case <-ctx.Done():
			fmt.Println("Closing Producer Process")
			return false
		}

	}
}
