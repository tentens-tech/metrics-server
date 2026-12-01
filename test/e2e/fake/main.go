// Command fake is a minimal stand-in for a vmagent used by the e2e tests.
//
// It accepts the push-mode requests of metrics-server and records them:
//
//	POST /api/v1/import/prometheus  records the request, answers 204
//	GET  /posts                     every recorded request, oldest first
//	GET  /count                     number of recorded requests
//	POST /reset                     forgets the recorded requests
//
// Flags: -addr (default :8429), -fail-first N answers the first N pushes with
// HTTP 503, to check that a failed push doesn't break the sender.
package main

import (
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

const importPath = "/api/v1/import/prometheus"

type post struct {
	method      string
	path        string
	contentType string
	body        string
}

func main() {
	addr := flag.String("addr", ":8429", "listen address")
	failFirst := flag.Int("fail-first", 0, "answer the first N pushes with 503")
	flag.Parse()

	var (
		mu    sync.Mutex
		posts []post
		seen  int
	)

	mux := http.NewServeMux()
	mux.HandleFunc(importPath, func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		seen++
		if seen <= *failFirst {
			log.Printf("push #%d rejected (fail-first)", seen)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		posts = append(posts, post{
			method:      r.Method,
			path:        r.URL.Path,
			contentType: r.Header.Get("Content-Type"),
			body:        string(body),
		})
		log.Printf("push #%d recorded: %d bytes", seen, len(body))
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/posts", func(w http.ResponseWriter, _ *http.Request) {
		// The recorded bodies are echoed back verbatim: serve them as plain
		// text so a browser never renders them as HTML.
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		mu.Lock()
		defer mu.Unlock()
		var b strings.Builder
		for i, p := range posts {
			fmt.Fprintf(&b, "### POST %d %s %s content-type=%s\n%s", i+1, p.method, p.path, p.contentType, p.body)
			if !strings.HasSuffix(p.body, "\n") {
				b.WriteString("\n")
			}
		}
		_, _ = io.WriteString(w, b.String())
	})
	mux.HandleFunc("/count", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintln(w, len(posts))
	})
	mux.HandleFunc("/reset", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		posts = nil
		seen = 0
		w.WriteHeader(http.StatusNoContent)
	})

	log.Printf("fake vmagent listens on %s", *addr)
	log.Fatal((&http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}).ListenAndServe())
}
