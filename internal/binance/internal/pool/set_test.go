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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"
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
				var changes []Change
				config := func(cfg *Config) {
					cfg.Dir = dir
					cfg.OnChange = func(c Change) { changes = append(changes, c) }
				}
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
				limitsOnly := 0
				for _, ch := range changes {
					if ch.Err != nil {
						t.Error(ch.Err)
					}
					if ch.File == limitsFile {
						limitsOnly++ // the model has no raw window
					}
				}
				if changed := len(changes) - limitsOnly; changed > 1 {
					t.Errorf("%d changes: %v", changed, changes)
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
		var changes []Change
		config := func(cfg *Config) {
			cfg.Dir = dir
			cfg.OnChange = func(c Change) { changes = append(changes, c) }
		}
		s, m := openSet(t, config), newModel(0, 0, weight1m, raw5m)
		begin(t, s, m)
		if len(changes) != 0 {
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
		if err := s.SetLimits("request", "rest", m.windows); err != nil {
			t.Fatal(err)
		}
		burn(s)
		if len(changes) != 2 || changes[0].Name != "request/weight/3m0s" || changes[0].New != 300 || changes[1].Name != "request/weight/1m0s" || changes[1].New != 0 {
			t.Errorf("changes: %v", changes)
		}

		time.Sleep(10 * time.Minute)
		again := openSet(t, config)
		begin(t, again, m)
		if len(changes) != 2 {
			t.Errorf("the file did not keep the limits: %v", changes)
		}
		burn(again)
	})
}

// TestSources: hosts that share a pool tell different limits.
func TestSources(t *testing.T) {
	s := openSet(t, nil)
	set := func(source string, limit int, want int) {
		t.Helper()
		if err := s.SetLimits("request", source, []Window{{Kind: Weight, Every: time.Minute, Limit: limit}}); err != nil {
			t.Fatal(err)
		}
		if got := s.limits["request"].windows()[0].Limit; got != want {
			t.Errorf("limit %d, want %d", got, want)
		}
	}
	set("fapi", 2400, 2400)
	set("dapi", 1200, 1200)
	set("fapi", 6000, 1200)
	set("dapi", 5000, 5000)
}

func TestSetLimitsErrors(t *testing.T) {
	s := openSet(t, nil)
	for name, err := range map[string]error{
		"no pool":    s.SetLimits("nope", "rest", []Window{weight1m}),
		"fixed":      s.SetLimits("handshake", "rest", []Window{conn5m}),
		"no windows": s.SetLimits("request", "rest", nil),
		"no limit":   s.SetLimits("request", "rest", []Window{{Kind: Weight, Every: time.Minute}}),
	} {
		if err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if err := s.SetLimits("request", "rest", []Window{{Kind: Weight, Every: time.Minute, Limit: 10}}); err != nil {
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
		var changes []Change
		return openSet(t, func(c *Config) {
			c.Dir = dir
			c.OnChange = func(c Change) { changes = append(changes, c) }
		}), changes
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
		write(t, dir, limitsFile, `{"request": {"usage": "reply", "windows": []}}`)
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
		var changes []Change
		s, err := Open(Config{Weights: []byte(testWeights), Limits: []byte(testLimits), Dir: dir, OnChange: func(c Change) { changes = append(changes, c) }})
		if err != nil {
			t.Fatal(err)
		}
		changes = nil
		if err := s.SetLimits("request", "rest", []Window{{Kind: Weight, Every: time.Minute, Limit: 1}}); err != nil {
			t.Error(err)
		}
		if len(changes) == 0 || changes[0].Err == nil {
			t.Errorf("changes: %v", changes)
		}
	})
	t.Run("no traces", func(t *testing.T) {
		dir := t.TempDir()
		s, _ := open(t, dir)
		for limit := 1; limit < 5; limit++ {
			if err := s.SetLimits("request", "rest", []Window{{Kind: Weight, Every: time.Minute, Limit: limit}}); err != nil {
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
	for name, c := range map[string][2]string{
		"not json":            {`{`, testLimits},
		"unknown member":      {`{"rest": {"a": {"pool": "request", "weight": 1, "wieght": 2}}}`, testLimits},
		"no pool":             {`{"rest": {"a": {"pool": "nope", "weight": 1}}}`, testLimits},
		"no record":           {`{"rest": {"a": null}}`, testLimits},
		"no weight":           {`{"rest": {"a": {"pool": "request"}}}`, testLimits},
		"two ways":            {`{"rest": {"a": {"pool": "request", "weight": 1, "each": 2}}}`, testLimits},
		"negative":            {`{"rest": {"a": {"pool": "request", "weight": -1}}}`, testLimits},
		"tiers out of order":  {`{"rest": {"a": {"pool": "request", "tiers": [[5, 1], [5, 2]]}}}`, testLimits},
		"charges and weight":  {`{"rest": {"a": {"weight": 1, "charges": [{"pool": "request", "weight": 1}]}}}`, testLimits},
		"charge without pool": {`{"rest": {"a": {"charges": [{"pool": "nope", "weight": 1}]}}}`, testLimits},
		"a pool twice":        {`{"rest": {"a": {"charges": [{"pool": "request"}, {"pool": "request"}]}}}`, testLimits},
		"negative charge":     {`{"rest": {"a": {"charges": [{"pool": "request", "raw": -1}]}}}`, testLimits},
		"usage":               {`{}`, `{"a": {"usage": "maybe", "windows": [{"kind": "raw", "every": "1m", "limit": 1}]}}`},
		"kind":                {`{}`, `{"a": {"usage": "none", "windows": [{"kind": "orders", "every": "1m", "limit": 1}]}}`},
		"interval":            {`{}`, `{"a": {"usage": "none", "windows": [{"kind": "raw", "every": "1 minute", "limit": 1}]}}`},
		"fixed calendar":      {`{}`, `{"a": {"usage": "none", "fixed": true, "windows": [{"kind": "raw", "every": "1m", "limit": 1}]}}`},
	} {
		if _, err := Open(Config{Weights: []byte(c[0]), Limits: []byte(c[1])}); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if _, err := Open(Config{Weights: []byte(testWeights), Limits: []byte(testLimits), Reserve: 1}); err == nil {
		t.Error("a reserve of everything")
	}
}
