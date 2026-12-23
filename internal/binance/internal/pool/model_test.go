// Copyright 2026 Vasiliy Vdovin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pool

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/pequin/exmd/internal/journal"
	"github.com/pequin/exmd/internal/stamp"
)

// model is an exchange: it has its own clock, counts requests in windows by
// that clock, and answers 429 to whoever goes over a limit.
type model struct {
	start  time.Time
	offset time.Duration // how far its clock is ahead of the local one
	rate   float64       // and how much faster it runs

	mu         sync.Mutex
	windows    []Window
	counts     map[Window]map[int64]int
	attempts   []time.Time // connections, for a sliding window
	violations int
	over       map[Kind]int // the violations by kind
	peak       int          // the most weight in one interval
}

func newModel(offset time.Duration, rate float64, windows ...Window) *model {
	return &model{start: time.Now(), offset: offset, rate: rate, windows: windows, counts: map[Window]map[int64]int{}}
}

func (m *model) now() stamp.Time {
	d := time.Since(m.start)
	return stamp.Time(m.start.Add(m.offset).UnixNano() + int64(d) + int64(float64(d)*m.rate))
}

func (m *model) violate(w Window) {
	if m.over == nil {
		m.over = map[Kind]int{}
	}
	m.violations++
	m.over[w.Kind]++
}

// result returns the violations and the peak once the requests that are late
// have landed.
func (m *model) result() (violations, peak int, over map[Kind]int) {
	time.Sleep(lateness)
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.violations, m.peak, m.over
}

// serve counts a request at the moment it lands.
func (m *model) serve(c Cost) Reply {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	r := Reply{Status: 200, Server: now / 1e6 * 1e6, Unit: time.Millisecond}
	for _, w := range m.windows {
		n := c.of(w.Kind)
		if w.Sliding {
			for range n {
				m.attempts = append(m.attempts, time.Now())
			}
			recent := 0
			for _, at := range m.attempts {
				if time.Since(at) < w.Every {
					recent++
				}
			}
			if recent > w.Limit {
				r.Status = 429
				m.violate(w)
			}
			continue
		}
		if m.counts[w] == nil {
			m.counts[w] = map[int64]int{}
		}
		i := int64(now) / int64(w.Every)
		m.counts[w][i] += n
		if m.counts[w][i] > w.Limit {
			r.Status, r.RetryAfter = 429, time.Duration(int64(w.Every)-int64(now)%int64(w.Every))
			m.violate(w)
		}
		if w.Kind == Weight {
			m.peak = max(m.peak, m.counts[w][i])
			r.Used = append(r.Used, Usage{w.Every, m.counts[w][i]})
		}
	}
	return r
}

const (
	testWeights = `{
  "rest": {
    "time":    {"pool": "request", "weight": 1, "service": true},
    "depth":   {"pool": "request", "tiers": [[100, 5], [500, 25], [1000, 50]]},
    "ticker":  {"pool": "request", "tiers": [[20, 2], [100, 40]], "all": 80},
    "day":     {"pool": "request", "each": 4, "max": 200},
    "funding": {"pool": "funding"}
  },
  "rest2": {
    "time":    {"pool": "request", "weight": 1, "service": true}
  },
  "ws": {
    "dial":    {"charges": [{"pool": "request", "weight": 2, "raw": 1}, {"pool": "handshake", "connections": 1}]},
    "heavy":   {"charges": [{"pool": "request", "weight": 100, "raw": 1}, {"pool": "zone", "connections": 2}]}
  }
}`
	testLimits = `{"pools": {
  "request":   {"usage": "reply", "windows": [{"kind": "weight", "every": "1m", "limit": 600}, {"kind": "raw", "every": "5m", "limit": 700}]},
  "funding":   {"usage": "none", "fixed": true, "windows": [{"kind": "raw", "every": "5m", "limit": 50, "sliding": true}]},
  "handshake": {"usage": "none", "fixed": true, "windows": [{"kind": "connections", "every": "5m", "limit": 30, "sliding": true}]},
  "zone":      {"usage": "none", "fixed": true, "windows": [{"kind": "connections", "every": "5m", "limit": 1, "sliding": true}]}
}, "hosts": {
  "rest":  {"tells": {"weight": "request", "raw": "request"}},
  "rest2": {"tells": {"weight": "request"}},
  "ws":    {"tells": {"connections": "handshake"}, "socket": {"messages": 5, "every": "1s", "streams": 1024, "request": 2000, "load": 100000, "lifetime": "24h"}}
}}`
)

var (
	weight1m = Window{Kind: Weight, Every: time.Minute, Limit: 600}
	raw5m    = Window{Kind: Raw, Every: 5 * time.Minute, Limit: 700}
	conn5m   = Window{Kind: Connections, Every: 5 * time.Minute, Limit: 30, Sliding: true}

	timeCall = Call{Host: "rest", Name: "time"}
	dialCall = Call{Host: "ws", Name: "dial"}
)

func depth(limit int) Call { return Call{"rest", "depth", limit} }

func openSet(t testing.TB, change func(*Config)) *Set {
	t.Helper()
	cfg := Config{Weights: []byte(testWeights), Limits: []byte(testLimits), Log: slog.New(slog.DiscardHandler)}
	if change != nil {
		change(&cfg)
	}
	s, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// begin starts a set the way a venue does: the time first, then the limits.
func begin(t testing.TB, s *Set, m *model) {
	t.Helper()
	if _, err := do(t.Context(), s, m, timeCall, Cost{Weight: 1, Raw: 1}, 50*time.Millisecond, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	var windows []Window
	for _, w := range m.windows {
		if !w.Sliding {
			windows = append(windows, w)
		}
	}
	if err := s.SetLimits("rest", withRaw(windows)); err != nil {
		t.Fatal(err)
	}
}

// withRaw adds the limit of requests, which the host rest always tells.
func withRaw(windows []Window) []Window {
	if !slices.ContainsFunc(windows, func(w Window) bool { return w.Kind == Raw }) {
		windows = append(slices.Clone(windows), raw5m)
	}
	return windows
}

// Change is what the log says of a correction or of a file.
type Change struct {
	File, Name string
	Old, New   int
	Err        error
}

// collector is a slog.Handler that keeps the records.
type collector struct {
	mu      sync.Mutex
	records []slog.Record
	json    bytes.Buffer
}

func (c *collector) Enabled(context.Context, slog.Level) bool { return true }
func (c *collector) WithAttrs([]slog.Attr) slog.Handler       { return c }
func (c *collector) WithGroup(string) slog.Handler            { return c }
func (c *collector) Handle(ctx context.Context, r slog.Record) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.records = append(c.records, r)
	return slog.NewJSONHandler(&c.json, nil).Handle(ctx, r)
}

// take returns the records of an event since the last call.
func (c *collector) take(event string) (found []map[string]slog.Value) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.records = slices.DeleteFunc(c.records, func(r slog.Record) bool {
		if r.Message != event {
			return false
		}
		m := map[string]slog.Value{}
		r.Attrs(func(a slog.Attr) bool { m[a.Key] = a.Value; return true })
		found = append(found, m)
		return true
	})
	return found
}

func (c *collector) changes() (changes []Change) {
	for _, m := range c.take(journal.Changed) {
		changes = append(changes, Change{File: m["file"].String(), Name: m["what"].String(), Old: int(m["old"].Int64()), New: int(m["new"].Int64())})
	}
	for _, m := range c.take(journal.FileFailed) {
		changes = append(changes, Change{File: m["file"].String(), Err: m["err"].Any().(error)})
	}
	return changes
}

// do makes a call that costs real on the exchange.
func do(ctx context.Context, s *Set, m *model, call Call, real Cost, there, back time.Duration) (Reply, error) {
	ticket, err := s.Acquire(ctx, call)
	if err != nil {
		return Reply{}, err
	}
	defer ticket.Lost()
	time.Sleep(there)
	r := m.serve(real)
	time.Sleep(back)
	ticket.Done(r)
	return r, nil
}
