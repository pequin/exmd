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

package poll

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/stamp"
)

const (
	testWeights = `{"rest": {
  "time":  {"pool": "main", "weight": 1, "service": true},
  "light": {"pool": "main", "weight": 1},
  "book":  {"pool": "main", "weight": 20},
  "stat":  {"pool": "stat"}
}}`
	testLimits = `{"pools": {
  "main": {"usage": "reply", "parallel": 10, "windows": [{"kind": "weight", "every": "1m", "limit": 600}]},
  "stat": {"usage": "none", "fixed": true, "windows": [{"kind": "raw", "every": "5m", "limit": 100, "sliding": true}]}
}, "hosts": {"rest": {"tells": {"weight": "main"}}}}`
)

var light, stat = pool.Call{Host: "rest", Name: "light"}, pool.Call{Host: "rest", Name: "stat"}

// exchange replies to requests that take some time.
type exchange struct {
	set  *pool.Set
	took time.Duration

	mu     sync.Mutex
	used   map[int64]int // by minute
	status int           // of the next reply; 0: 200
	log    []string
	at     []time.Time
}

func newExchange(t *testing.T, log *slog.Logger) *exchange {
	t.Helper()
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	set, err := pool.Open(pool.Config{Weights: []byte(testWeights), Limits: []byte(testLimits), Log: log})
	if err != nil {
		t.Fatal(err)
	}
	return &exchange{set: set, took: 100 * time.Millisecond, used: map[int64]int{}}
}

func (x *exchange) open(t *testing.T) {
	t.Helper()
	if err := x.do(t.Context(), pool.Call{Host: "rest", Name: "time"}, 1); err != nil {
		t.Fatal(err)
	}
	if err := x.set.SetLimits("rest", []pool.Window{{Kind: pool.Weight, Every: time.Minute, Limit: 600}}); err != nil {
		t.Fatal(err)
	}
}

func (x *exchange) do(ctx context.Context, call pool.Call, weight int) error {
	ticket, err := x.set.Acquire(ctx, call)
	if err != nil {
		return err
	}
	defer ticket.Lost()
	select {
	case <-time.After(x.took / 2):
	case <-ctx.Done():
		return ctx.Err()
	}
	x.mu.Lock()
	minute := time.Now().Unix() / 60
	x.used[minute] += weight
	r := pool.Reply{
		Status: 200, Server: stamp.Time(time.Now().UnixNano()), Unit: time.Millisecond,
		Used: []pool.Usage{{Every: time.Minute, Count: x.used[minute]}},
	}
	if x.status != 0 {
		r.Status, r.RetryAfter = x.status, 90*time.Second
	}
	x.mu.Unlock()
	time.Sleep(x.took / 2)
	ticket.Done(r)
	if r.Status != 200 {
		return &wire.Error{Status: r.Status}
	}
	return nil
}

// row makes requests and remembers when.
func (x *exchange) row(name string, call pool.Call, weight int) Ask {
	return func(ctx context.Context) (func(), error) {
		x.mu.Lock()
		x.log, x.at = append(x.log, name), append(x.at, time.Now())
		x.mu.Unlock()
		return nil, x.do(ctx, call, weight)
	}
}

func (x *exchange) asked() (names []string, at []time.Time) {
	x.mu.Lock()
	defer x.mu.Unlock()
	names, at = x.log, x.at
	x.log, x.at = nil, nil
	return names, at
}

// once adds a row that is asked for once.
func once(q *Queue, name string, p Plan, ask Ask) *Row {
	return q.Add(name, func() Plan { return p }, func(ctx context.Context) (func(), error) {
		p = Plan{}
		return ask(ctx)
	})
}

// TestOrder: what is out of date the longest goes first, then what weighs more,
// and it is chosen when the request goes out.
func TestOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newExchange(t, nil)
		q := Open(Config{Set: x.set, Call: stat})
		defer q.Close()
		now := time.Now()
		done := map[string]bool{}
		add := func(name string, since int, weight int64) *Row {
			return q.Add(name, func() Plan {
				if done[name] {
					return Plan{}
				}
				return Plan{At: now, Since: stamp.Time(since), Weight: weight}
			}, func(ctx context.Context) (func(), error) {
				done[name] = true
				return x.row(name, stat, 0)(ctx)
			})
		}
		add("first", 9, 0) // goes at once, and the others gather behind it
		synctest.Wait()
		for i, name := range []string{"e", "b", "d", "c", "a"} {
			add(name, []int{5, 2, 3, 3, 1}[i], int64(i))
		}
		gone := add("gone", 0, 0)
		late := add("late", 7, 0)
		synctest.Wait()
		gone.Remove()
		time.Sleep(250 * time.Millisecond) // a and b are on their way or done
		late.plan = func() Plan { return Plan{At: now, Since: 1} }
		late.ask = func(ctx context.Context) (func(), error) {
			late.plan = func() Plan { return Plan{} }
			return x.row("late", stat, 0)(ctx)
		}
		late.Wake()
		time.Sleep(time.Second)
		if names, _ := x.asked(); !slices.Equal(names, []string{"first", "a", "b", "late", "c", "d", "e"}) {
			t.Error(names)
		}
	})
}

// TestTime: a row goes at its time, and the plan is asked for once more then.
func TestTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newExchange(t, nil)
		q := Open(Config{Set: x.set, Call: stat})
		defer q.Close()
		begun := time.Now()
		once(q, "later", Plan{At: begun.Add(time.Minute)}, x.row("later", stat, 0))
		once(q, "soon", Plan{At: begun.Add(time.Second)}, x.row("soon", stat, 0))
		q.Add("never", func() Plan { return Plan{} }, x.row("never", stat, 0))
		moved := begun.Add(2 * time.Second)
		q.Add("moved", func() Plan {
			at := moved
			if time.Since(begun) >= 2*time.Second { // something has happened that nobody has told of
				at = begun.Add(3 * time.Second)
			}
			if time.Since(begun) > 3*time.Second {
				return Plan{}
			}
			return Plan{At: at}
		}, x.row("moved", stat, 0))
		time.Sleep(2 * time.Minute)
		names, at := x.asked()
		if !slices.Equal(names, []string{"soon", "moved", "later"}) {
			t.Fatal(names)
		}
		for i, want := range []time.Duration{time.Second, 3 * time.Second, time.Minute} {
			if d := at[i].Sub(begun); d != want {
				t.Errorf("%s went after %v, want %v", names[i], d, want)
			}
		}
	})
}

// TestWake: what happens while a request is on its way is not lost, and one that
// happens while the plan is made is neither.
func TestWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newExchange(t, nil)
		q := Open(Config{Set: x.set, Call: stat})
		defer q.Close()
		var mu sync.Mutex
		due := time.Now()
		set := func(at time.Time) { mu.Lock(); due = at; mu.Unlock() }
		var slow chan struct{}
		r := q.Add("row", func() Plan {
			mu.Lock()
			at, wait := due, slow
			mu.Unlock()
			if wait != nil {
				<-wait
			}
			return Plan{At: at}
		}, func(ctx context.Context) (func(), error) {
			set(time.Time{})
			return x.row("row", stat, 0)(ctx)
		})
		time.Sleep(50 * time.Millisecond) // on its way
		set(time.Now().Add(time.Second))
		r.Wake()
		r.Wake()
		time.Sleep(2 * time.Second)
		if names, at := x.asked(); len(names) != 2 || at[1].Sub(at[0]) != 1050*time.Millisecond {
			t.Error(names, at)
		}

		// The plan is being made, with what was known before.
		wait := make(chan struct{})
		mu.Lock()
		slow = wait
		mu.Unlock()
		go r.Wake()
		synctest.Wait()
		mu.Lock()
		due, slow = time.Now(), nil
		mu.Unlock()
		r.Wake()
		close(wait)
		time.Sleep(time.Second)
		if names, _ := x.asked(); len(names) != 1 {
			t.Error(names)
		}
	})
}

// TestRemove: what comes for a row that has been removed is not given out.
func TestRemove(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newExchange(t, nil)
		q := Open(Config{Set: x.set, Call: stat})
		defer q.Close()
		given := 0
		always := func() Plan { return Plan{At: time.Now()} }
		ask := func(ctx context.Context) (func(), error) {
			_, err := x.row("row", stat, 0)(ctx)
			return func() { given++ }, err
		}
		r := q.Add("row", always, ask)
		time.Sleep(350 * time.Millisecond) // the fourth is on its way
		r.Remove()
		r.Remove()
		r.Wake()
		time.Sleep(time.Second)
		if names, _ := x.asked(); given != 3 || len(names) != 4 {
			t.Errorf("%d given of %d", given, len(names))
		}
		// Those that sleep, too.
		r = q.Add("sleeps", func() Plan { return Plan{At: time.Now().Add(time.Second)} }, ask)
		r.Remove()
		time.Sleep(2 * time.Second)
		if names, _ := x.asked(); len(names) != 0 || q.rows != 0 {
			t.Error(names, q.rows)
		}
	})
}

// TestShare: a queue with heavy requests goes up to a share of its own, and what
// is above that is left to another queue of the same pool.
func TestShare(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newExchange(t, nil)
		x.open(t)
		var mu sync.Mutex
		count := map[string]int{}
		fill := func(name string, share float64) *Queue {
			q := Open(Config{Set: x.set, Call: light, Share: share})
			for i := range 100 {
				q.Add(fmt.Sprint(name, i), func() Plan { return Plan{At: time.Now(), Since: stamp.Time(i)} }, func(ctx context.Context) (func(), error) {
					err := x.do(ctx, light, 1)
					mu.Lock()
					count[name]++
					mu.Unlock()
					return nil, err
				})
			}
			return q
		}
		time.Sleep(time.Minute - time.Duration(time.Now().UnixNano()%int64(time.Minute)))
		half := fill("half", 0.5)
		defer half.Close()
		time.Sleep(30 * time.Second)
		usual := fill("usual", 0)
		defer usual.Close()
		time.Sleep(29 * time.Second)
		mu.Lock()
		defer mu.Unlock()
		if h, u := count["half"], count["usual"]; h < 290 || h > 310 || u < 200 || u > 210 {
			t.Errorf("%d and %d requests of 600, want half and up to 85%%", h, u)
		}
	})
}

// TestHurry: a queue with a small share goes up to the usual one as long as the
// next row is in a hurry, at once, and not any longer.
func TestHurry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newExchange(t, nil)
		x.open(t)
		var mu sync.Mutex
		count, hurry := 0, false
		q := Open(Config{Set: x.set, Call: light, Share: 0.5})
		defer q.Close()
		for i := range 100 {
			q.Add(fmt.Sprint(i), func() Plan {
				mu.Lock()
				defer mu.Unlock()
				return Plan{At: time.Now(), Since: stamp.Time(i), Hurry: hurry}
			}, func(ctx context.Context) (func(), error) {
				err := x.do(ctx, light, 1)
				mu.Lock()
				count++
				mu.Unlock()
				return nil, err
			})
		}
		see := func(when string, want int) {
			t.Helper()
			mu.Lock()
			defer mu.Unlock()
			if count < want-10 || count > want {
				t.Errorf("%s: %d requests of 600, want %d", when, count, want)
			}
			count = 0
		}
		time.Sleep(time.Minute - time.Duration(time.Now().UnixNano()%int64(time.Minute)))
		mu.Lock()
		count = 0
		mu.Unlock()
		time.Sleep(30 * time.Second)
		see("usually", 300)
		mu.Lock()
		hurry = true
		mu.Unlock()
		q.mu.Lock()
		rows := slices.Clone(q.ready)
		q.mu.Unlock()
		for _, r := range rows {
			r.Wake()
		}
		time.Sleep(20 * time.Second)
		see("in a hurry", 210)
		mu.Lock()
		hurry = false
		mu.Unlock()
		q.mu.Lock()
		rows = slices.Clone(q.ready)
		q.mu.Unlock()
		for _, r := range rows {
			r.Wake()
		}
		time.Sleep(70*time.Second - time.Millisecond)
		see("and afterwards", 300)
	})
}

// TestFull: the limit is used up to the share, all rows get their turn, and what
// others ask for goes first.
func TestFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newExchange(t, nil)
		x.open(t)
		q := Open(Config{Set: x.set, Call: light, Even: true})
		defer q.Close()
		const rows = 300
		var mu sync.Mutex
		count := map[int]int{}
		var at []time.Time
		for i := range rows {
			var last stamp.Time
			q.Add(fmt.Sprint(i), func() Plan { return Plan{At: time.Now(), Since: last} }, func(ctx context.Context) (func(), error) {
				err := x.do(ctx, light, 1)
				last = stamp.Time(time.Now().UnixNano())
				mu.Lock()
				count[i]++
				at = append(at, time.Now())
				mu.Unlock()
				return nil, err
			})
		}
		time.Sleep(time.Minute - time.Duration(time.Now().UnixNano()%int64(time.Minute)))
		mu.Lock()
		clear(count)
		at = nil
		mu.Unlock()
		time.Sleep(5 * time.Minute)
		mu.Lock()
		all, least, most := 0, 1<<30, 0
		for i := range rows {
			all, least, most = all+count[i], min(least, count[i]), max(most, count[i])
		}
		for i := 100; i < len(at); i++ {
			if d := at[i].Sub(at[i-100]); d < 10*time.Second { // 11.8
				t.Fatalf("100 requests in %v", d)
			}
		}
		mu.Unlock()
		if all < 5*510-20 || all > 5*510+20 || most-least > 1 {
			t.Errorf("%d requests in 5 minutes, want 2550; from %d to %d a row", all, least, most)
		}

		// Books take all there is.
		time.Sleep(time.Minute - time.Duration(time.Now().UnixNano()%int64(time.Minute)))
		begun := time.Now()
		var books sync.WaitGroup
		for range 10 {
			books.Go(func() {
				for range 4 {
					if err := x.do(t.Context(), pool.Call{Host: "rest", Name: "book"}, 20); err != nil {
						t.Error(err)
					}
				}
			})
		}
		books.Wait()
		if d := time.Since(begun); d < time.Minute || d > time.Minute+time.Second { // 800 of 600
			t.Errorf("the books took %v", d)
		}
		x.mu.Lock()
		defer x.mu.Unlock()
		for minute, n := range x.used {
			if n > 600 {
				t.Errorf("%d used in minute %d", n, minute)
			}
		}
	})
}

// TestUrgent: it does not wait for the others, nor for the pool to open.
func TestUrgent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newExchange(t, nil)
		q := Open(Config{Set: x.set, Call: light})
		defer q.Close()
		var opened atomic.Bool
		once(q, "info", Plan{At: time.Now(), Urgent: true}, func(context.Context) (func(), error) {
			x.open(t)
			opened.Store(true)
			return nil, nil
		})
		for i := range 600 { // more than the share, for the rest of this minute and after it
			q.Add(fmt.Sprint(i), func() Plan { return Plan{At: time.Now()} }, x.row("row", light, 1))
		}
		time.Sleep(20 * time.Second)
		if !opened.Load() {
			t.Fatal("the pool is closed")
		}
		names, _ := x.asked()
		if n := len(names); n < 500 || n > 520 {
			t.Errorf("%d rows, want the share, 510", n)
		}
		at := time.Now().Add(time.Second)
		once(q, "urgent", Plan{At: at, Urgent: true}, x.row("urgent", light, 1))
		time.Sleep(2 * time.Second)
		if names, went := x.asked(); !slices.Equal(names, []string{"urgent"}) || !went[0].Equal(at) {
			t.Error(names, went, at)
		}
	})
}

func TestErrors(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		want []time.Duration // between the requests
	}{
		{"no reply", &wire.TransportError{Err: errors.New("reset")}, []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second, time.Minute, time.Minute}},
		{"the exchange does not work", &wire.Error{Status: 502}, []time.Duration{2 * time.Second, 4 * time.Second}},
		{"too many", &wire.Error{Status: 429}, []time.Duration{2 * time.Second, 4 * time.Second}},
		{"refused", fmt.Errorf("x: %w", &wire.Error{Status: 400, Code: -1121}), []time.Duration{5 * time.Minute, 5 * time.Minute}},
		{"not to be read", &wire.FormatError{Err: errors.New("x")}, []time.Duration{5 * time.Minute}},
		{"wrong argument", fmt.Errorf("%w: x", wire.ErrArgument), []time.Duration{5 * time.Minute}},
		{"closed", pool.ErrClosed, []time.Duration{time.Second, time.Second}},
		{"none", nil, []time.Duration{time.Second, time.Second}},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				x := newExchange(t, nil)
				q := Open(Config{Set: x.set, Call: stat})
				defer q.Close()
				var mu sync.Mutex
				var at []time.Time
				given, fine := 0, false
				all := func() []time.Time { mu.Lock(); defer mu.Unlock(); return slices.Clone(at) }
				works := func(yes bool) { mu.Lock(); fine = yes; mu.Unlock() }
				last, every := time.Now(), time.Duration(0)
				r := q.Add("row", func() Plan { return Plan{At: last.Add(every)} }, func(context.Context) (func(), error) {
					mu.Lock()
					defer mu.Unlock()
					last, every = time.Now(), time.Millisecond
					if fine || c.err == nil {
						every = time.Second
					}
					at = append(at, last)
					if fine {
						return nil, nil
					}
					return func() { mu.Lock(); given++; mu.Unlock() }, c.err
				})
				for i, want := range c.want {
					synctest.Wait()
					r.Wake() // does not make it go earlier
					time.Sleep(want)
					synctest.Wait()
					if at := all(); len(at) != i+2 || at[i+1].Sub(at[i]) != want {
						t.Fatalf("%v after %d", at, i)
					}
				}
				mu.Lock()
				if given != len(at) {
					t.Errorf("%d given of %d", given, len(at))
				}
				mu.Unlock()
				// After a success it begins anew.
				works(true)
				time.Sleep(10 * time.Minute)
				synctest.Wait()
				works(false)
				n := len(all())
				time.Sleep(time.Second)
				synctest.Wait()
				time.Sleep(c.want[0])
				synctest.Wait()
				if at := all(); len(at) != n+2 {
					t.Errorf("%d requests, want 2", len(at)-n)
				}
			})
		})
	}
}

// TestBan: until its end nobody asks.
func TestBan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newExchange(t, nil)
		x.open(t)
		q := Open(Config{Set: x.set, Call: light})
		defer q.Close()
		q.Add("row", func() Plan { return Plan{At: time.Now()} }, x.row("row", light, 1))
		q.Add("urgent", func() Plan { return Plan{At: time.Now(), Urgent: true} }, x.row("urgent", light, 1))
		time.Sleep(time.Second)
		x.mu.Lock()
		x.status = 418
		x.mu.Unlock()
		time.Sleep(100 * time.Millisecond)
		x.mu.Lock()
		x.status = 0
		x.used = map[int64]int{}
		x.mu.Unlock()
		time.Sleep(85 * time.Second)
		used := func() int { x.mu.Lock(); defer x.mu.Unlock(); return len(x.used) }
		if used() > 0 {
			t.Error("asked during the ban")
		}
		time.Sleep(10 * time.Second)
		if used() == 0 {
			t.Error("nobody asks after it")
		}
	})
}

// TestClose: while requests are on their way, and others wait.
func TestClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x := newExchange(t, nil)
		x.open(t)
		q := Open(Config{Set: x.set, Call: light})
		given := 0
		for i := range 100 {
			q.Add("row", func() Plan { return Plan{At: time.Now(), Urgent: i%2 == 0} }, func(ctx context.Context) (func(), error) {
				return func() { given++ }, x.do(ctx, light, 1)
			})
		}
		time.Sleep(50 * time.Millisecond)
		q.Close()
		if given > 0 {
			t.Error("given out")
		}
		n := 0
		q.Add("after", func() Plan { n++; return Plan{At: time.Now()} }, x.row("after", light, 1)).Wake()
		time.Sleep(time.Second)
		if names, _ := x.asked(); len(names) > 0 || n > 0 {
			t.Error("a row of a closed queue")
		}
		q.Close()
	})
}

// TestSummary: one record an hour.
func TestSummary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log bytes.Buffer
		x := newExchange(t, nil)
		q := Open(Config{Set: x.set, Call: stat, Log: slog.New(slog.NewTextHandler(&log, nil))})
		var last time.Time
		q.Add("row", func() Plan { return Plan{At: last.Add(time.Minute)} }, func(context.Context) (func(), error) {
			last = time.Now()
			if last.Minute()%20 == 0 {
				return nil, errors.New("x")
			}
			return nil, nil
		})
		time.Sleep(2*time.Hour + time.Second)
		q.Close()
		lines := strings.Split(strings.TrimSpace(log.String()), "\n")
		if len(lines) != 2 || !strings.Contains(lines[1], `msg=polled pool=stat rows=1 asked=6`) || !strings.Contains(lines[1], "failed=3 late=0s") {
			t.Error(log.String())
		}
	})
}
