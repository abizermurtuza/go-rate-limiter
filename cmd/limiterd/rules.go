package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"time"

	"github.com/abizermurtuza/go-rate-limiter/limiter"
)

// ruleName also keeps names safe to print as Prometheus label values without escaping.
var ruleName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

func parseRules(data []byte) (map[string]limiter.Rule, error) {
	var c struct {
		Rules map[string]limiter.Rule `json:"rules"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields() // catch typos like "brust"
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("parse rules: %w", err)
	}
	if len(c.Rules) == 0 {
		return nil, errors.New("at least one rule is required")
	}
	var errs []error
	for name, r := range c.Rules {
		if !ruleName.MatchString(name) {
			errs = append(errs, fmt.Errorf("rule %q: names are 1-64 letters, digits, _ or -", name))
		}
		if err := r.Validate(); err != nil {
			errs = append(errs, fmt.Errorf("rule %q: %w", name, err))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return c.Rules, nil
}

// watchRules polls path and swaps in the rules whenever the file's contents change.
// An invalid edit is logged and ignored, so the last good rules keep applying.
func (s *server) watchRules(ctx context.Context, path string, last []byte, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		data, err := os.ReadFile(path)
		if err != nil || bytes.Equal(data, last) {
			continue // unreadable mid-save or unchanged: try again next tick
		}
		last = data
		rules, err := parseRules(data)
		if err != nil {
			slog.Error("rules reload rejected, keeping the current rules", "err", err)
			continue
		}
		s.rules.Store(&rules)
		slog.Info("rules reloaded", "rules", len(rules))
	}
}
