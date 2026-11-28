// Command obs-tailsampler is an OTLP/HTTP tail-sampling proxy.
//
// It buffers spans per trace, applies the configured keep policies once the
// trace is complete, and forwards only the traces worth storing.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

const maxBodyBytes = 16 << 20

func main() {
	configPath := flag.String("config", "config.json", "path to the proxy configuration")
	listen := flag.String("listen", "", "override the configured listen address")
	flag.Parse()

	cfg, err := LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	if *listen != "" {
		cfg.Listen = *listen
	}

	sampler, err := NewSampler(cfg)
	if err != nil {
		log.Fatalf("sampler: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go sampler.Run(ctx)

	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           routes(sampler),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	log.Printf("listening on %s, upstream %s, %d policies", cfg.Listen, cfg.Upstream, len(cfg.Policies))
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("serve: %v", err)
	}
	log.Print("stopped")
}

func routes(s *Sampler) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/traces", func(w http.ResponseWriter, r *http.Request) {
		var p otlpPayload
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
		if err := dec.Decode(&p); err != nil {
			http.Error(w, `{"error":"malformed OTLP/JSON payload"}`, http.StatusBadRequest)
			return
		}
		accepted, err := s.add(&p)
		if err != nil {
			log.Printf("accepted %d spans, skipped some: %v", accepted, err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"partialSuccess":{}}`))
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

func init() {
	log.SetOutput(os.Stderr)
	log.SetFlags(log.LstdFlags | log.Lmsgprefix)
	log.SetPrefix("tailsampler: ")
}
