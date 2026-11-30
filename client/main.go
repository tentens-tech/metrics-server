// Command client is an example client of metrics-server: it connects to the
// Unix domain socket and writes newline-delimited JSON metric events.
//
//	go run ./client -socket ./metric-server.sock -workers 10 -events 100
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"sync"
)

// Metric is the wire format of one event.
type Metric struct {
	Name      string            `json:"name"`
	Help      string            `json:"help,omitempty"`
	Labels    map[string]string `json:"labels,omitempty"`
	Operation string            `json:"op"` // inc, set or obs
	Value     float64           `json:"value"`
	Buckets   int               `json:"buckets,omitempty"`
	Width     float64           `json:"bucket_width,omitempty"`
}

func main() {
	socket := flag.String("socket", "./metric-server.sock", "path to the metrics-server Unix domain socket")
	workers := flag.Int("workers", 10, "number of concurrent writers")
	events := flag.Int("events", 100, "events per writer")
	flag.Parse()

	if err := run(*socket, *workers, *events); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(socket string, workers, events int) error {
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 1; w <= workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			errs <- pushMetrics(socket, worker, events)
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// pushMetrics uses one connection per writer, so that events of different
// writers are never interleaved in the middle of a line.
func pushMetrics(socket string, worker, events int) error {
	conn, err := net.Dial("unix", socket)
	if err != nil {
		return err
	}
	defer conn.Close()

	enc := json.NewEncoder(conn) // Encode appends the newline that ends an event
	for i := 0; i < events; i++ {
		counter := Metric{
			Name:      "example_jobs_total",
			Help:      "Jobs processed by the example client.",
			Labels:    map[string]string{"worker": fmt.Sprint(worker)},
			Operation: "inc",
			Value:     1,
		}
		duration := Metric{
			Name:      "example_job_duration_ms",
			Labels:    map[string]string{"worker": fmt.Sprint(worker)},
			Operation: "obs",
			Value:     float64(i % 50),
			Buckets:   10,
			Width:     5,
		}
		if err := enc.Encode(counter); err != nil {
			return err
		}
		if err := enc.Encode(duration); err != nil {
			return err
		}
	}
	return nil
}
