// Command limiterd is one node of the distributed rate limiter. Callers pick the node
// that owns a key by rendezvous hashing, so nodes never talk to each other.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	listen := flag.String("listen", ":9200", "address to listen on")
	rulesPath := flag.String("rules", "rules.json", "path to the JSON rules file, reloaded on change")
	flag.Parse()
	if err := run(*listen, *rulesPath); err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(listen, rulesPath string) error {
	data, err := os.ReadFile(rulesPath)
	if err != nil {
		return err
	}
	rules, err := parseRules(data)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	s := newServer(rules)
	go s.lim.SweepEvery(ctx, 10*time.Second)
	go s.watchRules(ctx, rulesPath, data, 2*time.Second)

	srv := &http.Server{
		Addr:              listen,
		Handler:           s.routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	slog.Info("listening", "addr", listen, "rules", len(rules))

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	slog.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
