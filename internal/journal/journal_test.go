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

package journal

import (
	"bytes"
	"encoding/json"
	"log"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type output struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.b.Write(p)
}

// take returns the records written since the last call.
func (o *output) take(t *testing.T) (records []map[string]any) {
	t.Helper()
	o.mu.Lock()
	defer o.mu.Unlock()
	for line := range strings.Lines(o.b.String()) {
		var r map[string]any
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatal(err)
		}
		records = append(records, r)
	}
	o.b.Reset()
	return records
}

func logger(o *output, level slog.Level) *slog.Logger {
	return New(slog.New(slog.NewJSONHandler(o, &slog.HandlerOptions{Level: level})))
}

// TestRepeats: the first is written at once, the rest once a minute with their
// number, also if there are no more of them.
func TestRepeats(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var o output
		l := logger(&o, slog.LevelInfo).With(Venue, "spot")
		for i := range 1000 {
			l.Error(BadFormat, Stream, "btcusdt@trade", "n", i)
			time.Sleep(time.Millisecond)
		}
		if r := o.take(t); len(r) != 1 || r[0]["n"] != 0.0 || r[0][Repeated] != nil {
			t.Fatalf("at once: %v", r)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if r := o.take(t); len(r) != 1 || r[0]["n"] != 999.0 || r[0][Repeated] != 999.0 || r[0][Venue] != "spot" {
			t.Fatalf("in a minute: %v", r)
		}
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		if r := o.take(t); len(r) != 0 {
			t.Fatalf("then: %v", r)
		}
		l.Error(BadFormat, Stream, "btcusdt@trade")
		if r := o.take(t); len(r) != 1 || r[0][Repeated] != nil {
			t.Fatalf("anew: %v", r)
		}
	})
}

// TestApart: only the same event of the same place is a repeat, and only of a
// warning or an error that is not about limits.
func TestApart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var o output
		l := logger(&o, slog.LevelDebug)
		spot, futures := l.With(Venue, "spot"), l.With(Venue, "derivatives")
		for _, c := range []struct {
			name string
			do   func()
			want int // records of two calls
		}{
			{"the same", func() { spot.Warn(Lost, Host, "a") }, 1},
			{"another venue", func() { futures.Warn(Lost, Host, "a") }, 1},
			{"another host", func() { spot.Warn(Lost, Host, "b") }, 1},
			{"another event", func() { spot.Warn(Refused, Host, "a") }, 1},
			{"another path", func() { spot.Error(BadFormat, Path, "/data/s") }, 1},
			{"another error in the same place", func() { spot.Warn(Lost, Host, "a", Err, "other") }, 0},
			{"a ban", func() { spot.Error(Banned, Host, "a") }, 2},
			{"429", func() { spot.Warn(TooMany, Host, "a") }, 2},
			{"info", func() { spot.Info(Connected, Host, "a") }, 2},
			{"debug", func() { spot.Debug(Request, Host, "a") }, 2},
			{"in a group", func() { spot.WithGroup("g").With(Host, "a").Warn(Gap, Host, "a") }, 1},
			{"in a group, another host of its own", func() { spot.WithGroup("g").With(Host, "b").Warn(Gap, Host, "b") }, 0},
		} {
			c.do()
			c.do()
			if r := o.take(t); len(r) != c.want {
				t.Errorf("%s: %d records, want %d: %v", c.name, len(r), c.want, r)
			}
		}
	})
}

// TestUTC: a machine in another time zone writes UTC, also if the program has
// set no logger, and in a record that comes later than its event.
func TestUTC(t *testing.T) {
	zone := time.Local
	defer func() { time.Local = zone }()
	time.Local = time.FixedZone("east", 5*60*60)
	utc := func(name, text string) {
		t.Helper()
		at, err := time.Parse(time.RFC3339, text)
		if err != nil || !strings.HasSuffix(text, "Z") {
			t.Errorf("%s: %q is not in UTC", name, text)
		}
		if d := time.Since(at); d < 0 || d > time.Hour {
			t.Errorf("%s: %q is another moment", name, text)
		}
	}

	var o output
	old, flags := log.Writer(), log.Flags()
	defer func() { log.SetOutput(old); log.SetFlags(flags) }()
	log.SetOutput(&o)
	New(nil).Info(Connected)
	line := o.b.String()
	o.b.Reset()
	text, _ := strings.CutPrefix(line, "time=")
	text, _, _ = strings.Cut(text, " ")
	utc("no logger: "+line, text)

	synctest.Test(t, func(t *testing.T) {
		var o output
		l := logger(&o, slog.LevelInfo)
		l.Info(Connected)
		l.Warn(Lost)
		l.Warn(Lost)
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		r := o.take(t)
		if len(r) != 3 {
			t.Fatalf("records: %v", r)
		}
		for _, r := range r {
			if s, _ := r["time"].(string); !strings.HasSuffix(s, "Z") {
				t.Errorf("%v: not in UTC", r)
			}
		}
	})
}

func TestNew(t *testing.T) {
	var o output
	old := slog.Default()
	defer slog.SetDefault(old)
	slog.SetDefault(slog.New(slog.NewJSONHandler(&o, nil)))
	l := New(nil)
	l.Info(Connected)
	if r := o.take(t); len(r) != 1 {
		t.Errorf("the default logger: %v", r)
	}
	if New(l) != l {
		t.Error("prepared twice")
	}
	if l.Enabled(t.Context(), slog.LevelDebug) {
		t.Error("the level of the user is not kept")
	}
	New(slog.New(slog.DiscardHandler)).Error(Banned)
}

// TestConcurrent is for the race detector.
func TestConcurrent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var o output
		l := logger(&o, slog.LevelInfo)
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				for range 500 {
					l.Warn(Lost, Host, "a")
					time.Sleep(time.Second)
				}
			})
		}
		wg.Wait()
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		written, total := 0, 0.0
		for _, r := range o.take(t) {
			written++
			if n, ok := r[Repeated].(float64); ok {
				total += n
			} else {
				total++
			}
		}
		if total != 4000 || written > 12 {
			t.Errorf("%d records tell of %v, want 4000", written, total)
		}
	})
}
