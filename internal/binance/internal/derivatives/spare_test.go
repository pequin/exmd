// Copyright 2026 Vasiliy Vdovin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package derivatives

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/feed"
)

// other is the streams that take the place of the watched ones.
type other struct {
	mu  sync.Mutex
	log []string
}

func (o *other) write(s string) { o.mu.Lock(); defer o.mu.Unlock(); o.log = append(o.log, s) }

func (o *other) Add(l ...feed.Stream) {
	for _, s := range l {
		o.write("+" + s.Symbol)
	}
}

func (o *other) Remove(l ...string) {
	for _, s := range l {
		o.write("-" + s)
	}
}

func (o *other) Close() { o.write("close") }

func (o *other) see(t *testing.T, what string, want ...string) {
	t.Helper()
	o.mu.Lock()
	defer o.mu.Unlock()
	if !slices.Equal(o.log, want) {
		t.Errorf("%s: %q, want %q", what, o.log, want)
	}
	o.log = nil
}

type listening func(from, to time.Time) bool

func (l listening) Listened(_ string, from, to time.Time) bool { return l(from, to) }

// TestWithheld: when silence means that a stream has gone, and when not.
func TestWithheld(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o := &other{}
		var mu sync.Mutex
		var asked []time.Duration
		var err error
		missing := func() bool { return false }
		begin := time.Now()
		s := newSpare(slog.New(slog.DiscardHandler), func() streams { return o }, func(context.Context) (func() bool, error) {
			mu.Lock()
			defer mu.Unlock()
			asked = append(asked, time.Since(begin).Round(time.Minute))
			return func() bool { mu.Lock(); defer mu.Unlock(); return missing() }, err
		})
		var down bool
		s.over(listening(func(from, to time.Time) bool {
			mu.Lock()
			defer mu.Unlock()
			if d := to.Sub(from); d != suspicion-grace {
				t.Errorf("asked about %v", d)
			}
			return !down
		}), func() string { return "A" })
		with := func(f func()) { mu.Lock(); defer mu.Unlock(); f() }
		time.Sleep(time.Hour)
		with(func() {
			if len(asked) > 0 {
				t.Error("nobody wants anything")
			}
		})
		s.set("A", true)
		time.Sleep(5 * time.Minute)
		o.see(t, "a quiet market")
		with(func() {
			if n := fmt.Sprint(asked); n != "[1h2m0s 1h4m0s]" {
				t.Errorf("asked after %v", n)
			}
			err = errors.New("no reply")
			missing = func() bool { t.Error("there is no reply"); return true }
		})
		time.Sleep(5 * time.Minute)
		o.see(t, "nobody knows")
		with(func() {
			err = nil
			missing = func() bool { s.events.Add(1); return true } // it was on its way
		})
		time.Sleep(5 * time.Minute)
		o.see(t, "it has come")
		first := true
		with(func() { missing = func() bool { defer func() { first = !first }(); return first } })
		time.Sleep(5 * time.Minute)
		o.see(t, "it has come in another way")
		with(func() { missing, down = func() bool { return true }, true })
		time.Sleep(time.Hour)
		o.see(t, "there is no connection")
		with(func() { down = false })
		time.Sleep(30 * time.Second)
		o.see(t, "it has gone", "+A")
		s.set("B", true)
		s.set("A", false)
		time.Sleep(time.Hour)
		o.see(t, "others", "+B", "-A")
		s.events.Add(1)
		time.Sleep(time.Minute)
		o.see(t, "it is back", "-B")
		s.set("A", true)
		o.see(t, "nothing to do")
		s.close()
		o.see(t, "the end", "close")
	})
}
