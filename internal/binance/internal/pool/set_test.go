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
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/exmd/internal/journal"
)

func TestWeights(t *testing.T) {
	s := openSet(t, nil)
	for _, c := range []struct {
		call Call
		want int // -1: not known
	}{
		{timeCall, 1}, {depth(1), 5}, {depth(100), 5}, {depth(101), 25}, {depth(1000), 50},
		{depth(1001), -1}, {depth(0), -1}, {depth(All), -1}, {depth(-7), -1},
		{Call{"rest", "ticker", 1}, 2}, {Call{"rest", "ticker", All}, 80},
		{Call{"rest", "day", 3}, 12}, {Call{"rest", "day", 50}, 200}, {Call{"rest", "day", 90}, 200}, {Call{"rest", "day", 0}, -1},
		{Call{"rest", "nope", 0}, -1}, {Call{"nope", "time", 0}, -1},
	} {
		charges, _, err := s.weights.charges(c.call)
		if c.want < 0 {
			if err == nil {
				t.Errorf("%v costs %v", c.call, charges)
			}
			continue
		}
		if err != nil || charges[0].Weight != c.want || charges[0].Raw != 1 {
			t.Errorf("%v costs %v, %v; want %d", c.call, charges, err, c.want)
		}
	}
}

// TestCorrectWeights: what the exchange charges ends up in the file.
func TestCorrectWeights(t *testing.T) {
	for _, c := range []struct {
		name string
		call Call
		real []int // what the exchange charges, request by request
		now  int   // what is believed after that
		file int   // what is in the file
	}{
		{"the same", depth(100), []int{5, 5, 5}, 5, 5},
		{"lower once", depth(100), []int{3}, 5, 5},
		{"lower twice", depth(100), []int{3, 3}, 3, 3},
		{"free", depth(100), []int{0, 0}, 0, 0},
		{"higher once: believed, not written", depth(100), []int{9}, 9, 5},
		{"higher three times", depth(100), []int{9, 12, 9}, 9, 9},
		{"somebody else's requests", depth(100), []int{9, 5, 9, 5, 30, 5}, 5, 5},
		{"all symbols", Call{"rest", "ticker", All}, []int{60, 60}, 60, 60},
		{"all symbols, free", Call{"rest", "ticker", All}, []int{0, 0}, 0, 0},
		{"for each symbol", Call{"rest", "day", 5}, []int{30, 30, 30}, 30, 6},
		{"for each symbol, not a multiple", Call{"rest", "day", 5}, []int{31, 31, 31}, 20, 4},
		{"the most for symbols", Call{"rest", "day", 60}, []int{100, 100}, 100, 100},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				dir := t.TempDir()
				var log collector
				config := func(cfg *Config) { cfg.Dir, cfg.Log = dir, slog.New(&log) }
				s, m := openSet(t, config), newModel(0, 0, weight1m)
				begin(t, s, m)
				time.Sleep(2 * time.Minute)
				// The first request only shows where the counter stands.
				for _, w := range append([]int{1}, c.real...) {
					call := c.call
					if w == 1 && call != timeCall {
						call = timeCall
					}
					if _, err := do(t.Context(), s, m, call, Cost{Weight: w}, time.Millisecond, time.Millisecond); err != nil {
						t.Fatal(err)
					}
				}
				number := func(s *Set) (believed, file int) {
					charges, _, err := s.weights.charges(c.call)
					if err != nil {
						t.Fatal(err)
					}
					r := s.weights[c.call.Host][c.call.Name]
					_, place, _ := r.weight(c.call.Size)
					return charges[0].Weight, *r.at(place)
				}
				if now, file := number(s); now != c.now || file != c.file {
					t.Errorf("believed %d, in the file %d; want %d and %d", now, file, c.now, c.file)
				}
				if _, file := number(openSet(t, config)); file != c.file {
					t.Errorf("after a restart %d, want %d", file, c.file)
				}
				want := 0
				if number, _ := number(openSet(t, nil)); number != c.file && c.call.Name != "day" || c.call.Name == "day" && c.file != 4 {
					want = 1
				}
				if changes := log.changes(); len(changes) != want || want == 1 && (changes[0].File != weightsFile || changes[0].Name != c.call.String() || changes[0].New != c.file) {
					t.Errorf("in the log: %v, want %d", changes, want)
				}
			})
		})
	}
}

// TestCorrectLimits: a minute becomes three, the limit drops, and the pool
// keeps to the new window at once and after a restart.
func TestCorrectLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		var log collector
		config := func(cfg *Config) { cfg.Dir, cfg.Log = dir, slog.New(&log) }
		s, m := openSet(t, config), newModel(0, 0, weight1m, raw5m)
		begin(t, s, m)
		if changes := log.changes(); len(changes) != 0 {
			t.Errorf("nothing changed, but: %v", changes)
		}
		burn := func(s *Set) {
			t.Helper()
			for range 60 {
				if _, err := do(t.Context(), s, m, depth(500), Cost{Weight: 25, Raw: 1}, 50*time.Millisecond, 50*time.Millisecond); err != nil {
					t.Fatal(err)
				}
			}
			if m.violations > 0 {
				t.Fatalf("%d over the limit", m.violations)
			}
		}
		burn(s)

		time.Sleep(10 * time.Minute)
		m.windows = []Window{{Kind: Weight, Every: 3 * time.Minute, Limit: 300}, raw5m}
		if err := s.SetLimits("rest", m.windows); err != nil {
			t.Fatal(err)
		}
		burn(s)
		if changes := log.changes(); len(changes) != 2 || changes[0].Name != "request/weight/3m0s" || changes[0].New != 300 || changes[1].Name != "request/weight/1m0s" || changes[1].New != 0 {
			t.Errorf("changes: %v", changes)
		}

		time.Sleep(10 * time.Minute)
		again := openSet(t, config)
		begin(t, again, m)
		if changes := log.changes(); len(changes) != 0 {
			t.Errorf("the file did not keep the limits: %v", changes)
		}
		burn(again)
	})
}

// TestSources: hosts that share a pool tell different limits.
func TestSources(t *testing.T) {
	s := openSet(t, nil)
	set := func(host string, limit int, want int) {
		t.Helper()
		windows := []Window{{Kind: Weight, Every: time.Minute, Limit: limit}}
		if host == "rest" {
			windows = withRaw(windows)
		}
		if err := s.SetLimits(host, windows); err != nil {
			t.Fatal(err)
		}
		if got := s.limits.Pools["request"].windows()[0].Limit; got != want {
			t.Errorf("limit %d, want %d", got, want)
		}
	}
	set("rest", 2400, 2400)
	set("rest2", 1200, 1200)
	set("rest", 6000, 1200)
	set("rest2", 5000, 5000)
}

// TestTold: every limit goes to the pool it is of.
func TestTold(t *testing.T) {
	var log collector
	dir := t.TempDir()
	config := func(c *Config) { c.Dir, c.Log = dir, slog.New(&log) }
	s := openSet(t, config)

	// A pool that is open from the start learns its limit, too, and knows no
	// better than before when its window starts.
	if err := s.SetLimits("ws", []Window{{Kind: Connections, Every: 5 * time.Minute, Limit: 20}, weight1m}); err != nil {
		t.Fatal(err)
	}
	want := []Window{{Kind: Connections, Every: 5 * time.Minute, Limit: 20, Sliding: true}}
	for _, s := range []*Set{s, openSet(t, config)} {
		if got := s.limits.Pools["handshake"].windows(); !slices.Equal(got, want) || s.pools["handshake"].windows[0].Limit != 20 {
			t.Errorf("handshake: %v", got)
		}
	}
	if u := log.take(journal.Unknown); len(u) != 1 || u[0]["kind"].String() != "weight" || u[0]["host"].String() != "ws" {
		t.Errorf("a limit that is not in the file: %v", u)
	}
	if c := log.changes(); len(c) != 1 || c[0].Old != 30 || c[0].New != 20 {
		t.Errorf("changes: %v", c)
	}
	if l := log.take(journal.Limits); len(l) != 1 || l[0]["pool"].String() != "handshake" || l[0]["windows"].String() != "[20 connections in 5m0s]" {
		t.Errorf("loaded: %v", l)
	}
	// The same again is nothing new.
	if err := s.SetLimits("ws", []Window{{Kind: Connections, Every: 5 * time.Minute, Limit: 20}}); err != nil || len(log.changes())+len(log.take(journal.Limits)) > 0 {
		t.Errorf("the same again: %v", err)
	}
	// A new kind of limit does not stop the work.
	if err := s.SetLimits("rest", []Window{weight1m, raw5m, {Kind: "BYTES", Every: time.Minute, Limit: 1}}); err != nil {
		t.Error(err)
	}
	if u := log.take(journal.Unknown); len(u) != 1 || u[0]["kind"].String() != "BYTES" {
		t.Errorf("a new kind: %v", u)
	}
}

// TestLimitNotTold: the last limit that is known stays, and that is an error in
// the log.
func TestLimitNotTold(t *testing.T) {
	file := openSet(t, nil).pools["request"].windows
	limits := func(s *Set) (all []Window) {
		for _, w := range s.pools["request"].windows {
			all = append(all, w.Window)
		}
		slices.SortFunc(all, func(a, b Window) int { return strings.Compare(string(b.Kind), string(a.Kind)) })
		return all
	}
	var weight, raw Window
	for _, w := range file {
		if w.Kind == Weight {
			weight = w.Window
		} else {
			raw = w.Window
		}
	}
	low := Window{Kind: Weight, Every: time.Minute, Limit: weight.Limit / 2}
	for _, c := range []struct {
		name    string
		windows []Window
		want    []Window // after that
		later   []Window // and if the host has told low before
		records int
	}{
		{"nothing", nil, []Window{weight, raw}, []Window{low, raw5m}, 2},
		{"no raw", []Window{weight1m}, []Window{weight1m, raw}, []Window{weight1m, raw5m}, 1},
		{"no weight", []Window{raw5m}, []Window{weight, raw5m}, []Window{low, raw5m}, 1},
		{"a limit of 0", []Window{{Kind: Weight, Every: time.Minute}, raw5m}, []Window{weight, raw5m}, []Window{low, raw5m}, 1},
		{"no interval", []Window{{Kind: Weight, Limit: 5}, raw5m}, []Window{weight, raw5m}, []Window{low, raw5m}, 1},
	} {
		for _, before := range []bool{false, true} {
			log := &collector{}
			s := openSet(t, func(c *Config) { c.Log = slog.New(log) })
			want := c.want
			if before {
				want = c.later
				if err := s.SetLimits("rest", []Window{low, raw5m}); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.SetLimits("rest", c.windows); err != nil {
				t.Errorf("%s: %v", c.name, err)
			}
			if got := limits(s); !slices.Equal(got, want) || !s.pools["request"].open {
				t.Errorf("%s, told before %v: %v, want %v", c.name, before, got, want)
			}
			if n := len(log.take(journal.BadLimit)); n != c.records {
				t.Errorf("%s: %d records, want %d", c.name, n, c.records)
			}
		}
	}
}

func TestSetLimitsErrors(t *testing.T) {
	s := openSet(t, nil)
	if s.SetLimits("nope", []Window{weight1m, raw5m}) == nil {
		t.Error("no host, and no error")
	}
	if _, err := s.Acquire(t.Context(), depth(100)); err != ErrClosed {
		t.Errorf("after errors only: %v", err)
	}
	if err := s.SetLimits("rest", []Window{{Kind: Weight, Every: time.Minute, Limit: 10}, raw5m}); err != nil {
		t.Fatal(err)
	}
	s.pools["request"].clock.Observe(time.Now(), time.Now(), 1e18, 1)
	if _, err := s.Acquire(t.Context(), depth(1000)); err != ErrTooHeavy {
		t.Errorf("a request over the limit: %v", err)
	}
}

func TestFiles(t *testing.T) {
	write := func(t *testing.T, dir, name, text string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	open := func(t *testing.T, dir string) (*Set, []Change) {
		var log collector
		s := openSet(t, func(c *Config) { c.Dir, c.Log = dir, slog.New(&log) })
		return s, log.changes()
	}

	t.Run("round trip", func(t *testing.T) {
		dir, s := t.TempDir(), openSet(t, nil)
		write(t, dir, weightsFile, string(s.weights.encode()))
		write(t, dir, limitsFile, string(s.limits.encode()))
		again, changes := open(t, dir)
		if len(changes) > 0 {
			t.Fatal(changes)
		}
		if a, b := string(s.weights.encode()), string(again.weights.encode()); a != b {
			t.Errorf("weights:\n%s\n%s", a, b)
		}
		if a, b := string(s.limits.encode()), string(again.limits.encode()); a != b || !strings.Contains(a, `"every":"5m"`) {
			t.Errorf("limits:\n%s\n%s", a, b)
		}
	})
	t.Run("broken", func(t *testing.T) {
		dir := t.TempDir()
		write(t, dir, weightsFile, `{"rest": {"depth"`)
		write(t, dir, limitsFile, `{"pools": {"request": {"usage": "reply", "windows": []}}}`)
		s, changes := open(t, dir)
		if len(changes) != 2 || changes[0].Err == nil || changes[1].Err == nil {
			t.Errorf("changes: %v", changes)
		}
		if c, _, err := s.weights.charges(depth(100)); err != nil || c[0].Weight != 5 {
			t.Errorf("the own weights are not used: %v, %v", c, err)
		}
	})
	t.Run("a new version of the program", func(t *testing.T) {
		dir := t.TempDir()
		// Corrected weights stay; a record that is built differently does not.
		write(t, dir, weightsFile, `{"rest": {
			"time": {"pool": "request", "weight": 9, "service": true},
			"depth": {"pool": "request", "tiers": [[77, 1]]},
			"gone": {"pool": "request", "weight": 1}}}`)
		s, changes := open(t, dir)
		if len(changes) > 0 {
			t.Error(changes)
		}
		if c, _, err := s.weights.charges(timeCall); err != nil || c[0].Weight != 9 {
			t.Errorf("time: %v, %v", c, err)
		}
		if c, _, err := s.weights.charges(depth(100)); err != nil || c[0].Weight != 5 {
			t.Errorf("depth: %v, %v", c, err)
		}
		if _, _, err := s.weights.charges(Call{"rest", "gone", 0}); err == nil {
			t.Error("a record that the program does not have")
		}
	})
	t.Run("cannot write", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "file")
		write(t, filepath.Dir(dir), "file", "")
		var log collector
		s := openSet(t, func(c *Config) { c.Dir, c.Log = dir, slog.New(&log) })
		// On Windows such a file cannot be told from one that is not there.
		log.changes()
		if err := s.SetLimits("rest", withRaw([]Window{{Kind: Weight, Every: time.Minute, Limit: 1}})); err != nil {
			t.Error(err)
		}
		if s.pools["request"].windows[0].Limit != 1 {
			t.Error("the limit does not hold without the file")
		}
		if c := log.changes(); len(c) != 2 || c[0].New != 1 || c[1].File != limitsFile || c[1].Err == nil {
			t.Errorf("in the log: %v", c)
		}
	})
	t.Run("no traces", func(t *testing.T) {
		dir := t.TempDir()
		s, _ := open(t, dir)
		for limit := 1; limit < 5; limit++ {
			if err := s.SetLimits("rest", withRaw([]Window{{Kind: Weight, Every: time.Minute, Limit: limit}})); err != nil {
				t.Fatal(err)
			}
		}
		entries, _ := os.ReadDir(dir)
		if len(entries) != 1 || entries[0].Name() != limitsFile {
			t.Errorf("in the directory: %v", entries)
		}
	})
}

func TestOwnFilesAreChecked(t *testing.T) {
	const pools = `{"pools": {"request": {"usage": "reply", "windows": [{"kind": "weight", "every": "1m", "limit": 9}]}}, "hosts": {"rest": {}}}`
	limits := func(old, new string) string {
		if strings.Count(pools, old) != 1 {
			t.Fatalf("%q is not in the limits", old)
		}
		return strings.Replace(pools, old, new, 1)
	}
	host := func(text string) string { return limits(`"rest": {}`, `"rest": `+text) }
	const one = `{"rest": {"a": {"pool": "request", "weight": 1}}}`
	open := func(weights, limits string) error {
		_, err := Open(Config{Weights: []byte(weights), Limits: []byte(limits), Log: slog.New(slog.DiscardHandler)})
		return err
	}
	if err := open(one, pools); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string][2]string{
		"not json":             {`{`, pools},
		"unknown member":       {`{"rest": {"a": {"pool": "request", "weight": 1, "wieght": 2}}}`, pools},
		"no pool":              {`{"rest": {"a": {"pool": "nope", "weight": 1}}}`, pools},
		"no record":            {`{"rest": {"a": null}}`, pools},
		"no weight":            {`{"rest": {"a": {"pool": "request"}}}`, pools},
		"two ways":             {`{"rest": {"a": {"pool": "request", "weight": 1, "each": 2}}}`, pools},
		"negative":             {`{"rest": {"a": {"pool": "request", "weight": -1}}}`, pools},
		"tiers out of order":   {`{"rest": {"a": {"pool": "request", "tiers": [[5, 1], [5, 2]]}}}`, pools},
		"charges and weight":   {`{"rest": {"a": {"weight": 1, "charges": [{"pool": "request", "weight": 1}]}}}`, pools},
		"charge without pool":  {`{"rest": {"a": {"charges": [{"pool": "nope", "weight": 1}]}}}`, pools},
		"a pool twice":         {`{"rest": {"a": {"charges": [{"pool": "request"}, {"pool": "request"}]}}}`, pools},
		"negative charge":      {`{"rest": {"a": {"charges": [{"pool": "request", "raw": -1}]}}}`, pools},
		"usage":                {one, limits(`"reply"`, `"maybe"`)},
		"kind":                 {one, limits(`"weight"`, `"orders"`)},
		"interval":             {one, limits(`"1m"`, `"1 minute"`)},
		"fixed calendar":       {one, limits(`"usage"`, `"fixed": true, "usage"`)},
		"host without weights": {`{}`, pools},
		"host without limits":  {one, limits(`"rest": {}`, ``)},
		"tells of no pool":     {one, host(`{"tells": {"weight": "nope"}}`)},
		"tells what is not":    {one, host(`{"tells": {"raw": "request"}}`)},
		"socket without dial":  {one, host(`{"socket": {"lifetime": "24h"}}`)},
		"dial without socket":  {`{"rest": {"dial": {"pool": "request", "weight": 1}}}`, pools},
		"socket forever":       {`{"rest": {"dial": {"pool": "request", "weight": 1}}}`, host(`{"socket": {}}`)},
		"too few messages":     {`{"rest": {"dial": {"pool": "request", "weight": 1}}}`, host(`{"socket": {"messages": 2, "every": "1s", "lifetime": "24h"}}`)},
		"messages in no time":  {`{"rest": {"dial": {"pool": "request", "weight": 1}}}`, host(`{"socket": {"messages": 5, "lifetime": "24h"}}`)},
		"streams, no load":     {`{"rest": {"dial": {"pool": "request", "weight": 1}}}`, host(`{"socket": {"streams": 5, "request": 9, "lifetime": "24h"}}`)},
		"counted parallel":     {one, limits(`"pools": {`, `"pools": {"extra": {"usage": "reply", "fixed": true, "parallel": 2, "windows": [{"kind": "raw", "every": "5m", "limit": 5, "sliding": true}]}, `)},
		"closed parallel":      {one, limits(`"pools": {`, `"pools": {"extra": {"usage": "none", "parallel": 2, "windows": [{"kind": "raw", "every": "5m", "limit": 5}]}, `)},
		"streams, no size":     {`{"rest": {"dial": {"pool": "request", "weight": 1}}}`, host(`{"socket": {"streams": 5, "load": 9, "lifetime": "24h"}}`)},
		"size, no streams":     {`{"rest": {"dial": {"pool": "request", "weight": 1}}}`, host(`{"socket": {"request": 5, "lifetime": "24h"}}`)},
	} {
		if open(c[0], c[1]) == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if _, err := Open(Config{Weights: []byte(one), Limits: []byte(pools), Reserve: 1}); err == nil {
		t.Error("a reserve of everything")
	}
}

// TestLog: a ban goes into the log once, with all that is needed to find out
// why, whether the logger writes JSON or text.
func TestLog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log collector
		m := newModel(0, 0, weight1m)
		s := openSet(t, func(c *Config) { c.Log = slog.New(&log) })
		begin(t, s, m)
		for range remembered + 5 {
			if _, err := do(t.Context(), s, m, depth(100), Cost{Weight: 5}, 50*time.Millisecond, 50*time.Millisecond); err != nil {
				t.Fatal(err)
			}
		}
		if n := len(log.take(journal.Request)); n != remembered+6 {
			t.Errorf("%d requests in the log", n)
		}
		ticket, err := s.Acquire(t.Context(), Call{"rest", "funding", 0})
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		ticket.Sending()
		time.Sleep(20 * time.Millisecond)
		ticket.Lost()
		if r := log.take(journal.Request); len(r) != 1 || r[0]["took"].Duration() != 20*time.Millisecond || r[0]["status"].Int64() != 0 || r[0]["cost"].Int64() != 1 || r[0]["pool"].String() != "funding" {
			t.Errorf("a lost request: %v", r)
		}

		// A dial, which is of two pools.
		if ticket, err = s.Dial(t.Context(), "ws", nil); err != nil {
			t.Fatal(err)
		}
		time.Sleep(30 * time.Millisecond)
		m.serve(Cost{Weight: 200}) // somebody else
		r := m.serve(Cost{Weight: 2})
		r.Status, r.RetryAfter, r.Code, r.Text = 418, 2*time.Minute, -1003, "IP banned"
		log.json.Reset()
		ticket.Done(r)
		bans := log.take(journal.Banned)
		if len(bans) != 1 {
			t.Fatalf("%d bans in the log", len(bans))
		}
		b := bans[0]
		if b["host"].String() != "ws" || b["pool"].String() != "request" || b["call"].String() != "ws/dial" || b["code"].Int64() != -1003 ||
			b["text"].String() != "IP banned" || b["wait"].Duration() != 2*time.Minute+banMargin || b["took"].Duration() != 30*time.Millisecond ||
			b["limit"].Int64() != 600 || b["used"].Int64()-b["expected"].Int64() != 200 || b["server"].Time().IsZero() {
			t.Errorf("a ban: %v", b)
		}
		text := b["recent"].Any().(recent).String()
		if n := strings.Count(text, ";") + 1; n != remembered || !strings.HasSuffix(text, "; 0s ago request ws/dial cost 2 used "+b["used"].String()+" status 418") {
			t.Errorf("%d recent requests: … %s", n, text[len(text)-200:])
		}
		var line struct {
			Msg    string
			Recent []struct {
				Ago, Pool, Call    string
				Cost, Used, Status int
			}
		}
		for l := range strings.Lines(log.json.String()) {
			if err := json.Unmarshal([]byte(l), &line); err != nil {
				t.Fatal(err)
			}
			if line.Msg == journal.Banned {
				break
			}
		}
		if n := len(line.Recent); n != remembered || line.Recent[n-3].Status != 0 || line.Recent[n-3].Call != "rest/funding" || line.Recent[n-3].Ago != "30ms" || line.Recent[0].Cost != 5 {
			t.Errorf("JSON: %+v", line)
		}

		time.Sleep(3 * time.Minute)
		if ticket, err = s.Acquire(t.Context(), depth(100)); err != nil {
			t.Fatal(err)
		}
		ticket.Done(Reply{Status: 429, RetryAfter: 7 * time.Second, Text: "slow down"})
		if r := log.take(journal.TooMany); len(r) != 1 || r[0]["wait"].Duration() != 7*time.Second || r[0]["text"].String() != "slow down" {
			t.Errorf("429: %v", r)
		}
	})
}

// TestSocket: the exchange never sees more messages than it allows, even if
// the network holds them up for a second and then brings them all at once.
func TestSocket(t *testing.T) {
	s := openSet(t, nil)
	if s.Socket("rest") != nil || s.Socket("nope") != nil {
		t.Error("a socket of a host without WebSocket")
	}
	if c := s.Socket("ws"); c.Streams != 1024 || c.Request != 2000 || c.Load != 100000 || c.Lifetime != 24*time.Hour {
		t.Errorf("%+v", c)
	}
	for _, messages := range []int{3, 4, 5, 10, 50} {
		synctest.Test(t, func(t *testing.T) {
			s.hosts["ws"].Socket.Messages = messages
			c := s.Socket("ws")
			start := time.Now()
			var sent []time.Duration
			for range 100 {
				if err := c.Wait(t.Context()); err != nil {
					t.Fatal(err)
				}
				sent = append(sent, time.Since(start))
			}
			if sent[0] != 0 {
				t.Errorf("the first message waits for %v", sent[0])
			}
			for i, from := range sent {
				n := 1 // a Pong
				for _, at := range sent[i:] {
					if at <= from+2*time.Second {
						n++
					}
				}
				if n > messages {
					t.Fatalf("%d messages of %d may arrive in one second", n, messages)
				}
			}
			if rate := 99 / sent[99].Seconds(); rate < float64(messages-2)/2*0.99 {
				t.Errorf("only %.2f messages a second of %d", rate, messages)
			}
		})
	}
	synctest.Test(t, func(t *testing.T) {
		s.hosts["ws"].Socket.Messages = 5
		c := s.Socket("ws")
		if err := c.Wait(canceled(t)); err != context.Canceled {
			t.Errorf("cancelled before: %v", err)
		}
		if err := c.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		var wg sync.WaitGroup
		for range 2 { // one waits for the time, one for its turn
			wg.Go(func() {
				if err := c.Wait(ctx); err != context.DeadlineExceeded {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		// Those who gave up have not used anything.
		start := time.Now()
		if err := c.Wait(t.Context()); err != nil || time.Since(start) != c.gap-100*time.Millisecond {
			t.Errorf("%v after %v", err, time.Since(start))
		}
	})
	synctest.Test(t, func(t *testing.T) {
		s.hosts["ws"].Socket.Messages = 0
		c := s.Socket("ws")
		start := time.Now()
		for range 1000 {
			if err := c.Wait(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if time.Since(start) > 0 {
			t.Error("waits without a limit")
		}
	})
}
