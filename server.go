package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
)

type StatsResponse struct {
	QueryDepth        int   `json:"query_depth"`
	ActiveWorker      int64 `json:"active_worker"`
	TotalProcessedjob int64 `json:"processed_job"`
	FailedJob         int64 `json:"failed_job"`
}

func newStatsResp(depth int, counteractive int64, counterfailed int64, processJob int64) *StatsResponse {
	return &StatsResponse{
		QueryDepth:        depth,
		ActiveWorker:      counteractive,
		TotalProcessedjob: processJob,
		FailedJob:         counterfailed,
	}
}

func runServer(chanval chan *Produce) {
	http.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		getStats(w, r, chanval)
	})
	fmt.Println("***********Server started*************")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
func getStats(w http.ResponseWriter, r *http.Request, chanval chan *Produce) {
	if r.Method != http.MethodGet {
		http.Error(w, "ONLY GET METHOD ALLOWED", http.StatusMethodNotAllowed)
		return
	}
	data := newStatsResp(len(chanval), counteractiveWorker, counterProcessed, counterFailed)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(data)
	w.WriteHeader(http.StatusAccepted)
}
