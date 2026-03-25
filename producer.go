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
	rate := 100
	tickerval := time.NewTicker(time.Second / time.Duration(rate))
	defer tickerval.Stop()
	for i := 0; i < 100000; i++ {
		select {
		case <-ctx.Done():
			fmt.Println("Closed Producer process")
			return
		case <-tickerval.C: //adaptive rate limiting also called controlled backpressure since sudden bakpresurre is rejecting 80% of jobs
			//job creation
			newJob := &Produce{
				Id:          i,
				PayloadType: p.PayloadType,
				Payload:     p.Payload + strconv.Itoa(i),
				Status:      "Pending",
			}

			ok := TryEnqueue(chanval, newJob, ctx)
			fmt.Println("******", len(chanval))

			if !ok {
				rate = rate / 2
				//newJob.Status = "Failed"//this is enqueu failure when queue is full then we are marking job as failed which is wrong it should be from worker side hence commenting it
				//counterFailed = counterFailed + 1
			} else {
				rate = rate + 5
			}
			if rate < 1 {
				rate = 1
			}
			tickerval.Reset(time.Second / time.Duration(rate))
		}

	}
}

func TryEnqueue(p chan *Produce, newJob *Produce, ctx context.Context) bool {

	select {
	case p <- newJob:
		return true
	default:
		return false
	}

}
