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
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/exmd/internal/stamp"
)

var (
	firstSeed = flag.Uint64("first", 0, "the first seed of TestNeverOver")
	seeds     = flag.Uint64("seeds", 150, "how many seeds TestNeverOver tries")
)

// TestNeverOver is the main one: whatever the clocks, the delays, the lost
// replies and the replies that do not tell, the exchange never sees more than
// its limits. By turns the seeds run into the limit of weight, of requests and
// of connections.
func TestNeverOver(t *testing.T) {
	for seed := *firstSeed; seed < *firstSeed+*seeds; seed++ {
		synctest.Test(t, func(t *testing.T) {
			r := rand.New(rand.NewPCG(seed, 2))
			m := newModel(r.N(48*time.Hour)-24*time.Hour, (r.Float64()*2-1)*400e-6, weight1m, raw5m, conn5m)
			limits, scarce := testLimits, []Kind{Weight, Raw, Connections}[seed%3]
			switch scarce {
			case Raw:
				m.windows[1].Limit = 60
			case Connections:
				m.windows[2].Limit = 8
				limits = strings.Replace(limits, `"limit": 30`, `"limit": 8`, 1)
			}
			delay := 300 * time.Millisecond
			if seed%2 == 0 {
				delay = time.Millisecond
			}
			// Some of the minute may be used by the process that ran before.
			m.serve(Cost{Weight: r.IntN(500)})
			s := openSet(t, func(c *Config) { c.Limits = []byte(limits) })
			begin(t, s, m)

			ctx, cancel := context.WithTimeout(t.Context(), 21*time.Minute)
			defer cancel()
			var wg sync.WaitGroup
			for i := range uint64(6) {
				wg.Go(func() {
					r := rand.New(rand.NewPCG(seed, 100+i))
					for ctx.Err() == nil {
						call, cost := depth(100), Cost{Weight: 5, Raw: 1}
						switch r.IntN(8) {
						case 0:
							call, cost = depth(1000), Cost{Weight: 50, Raw: 1}
						case 1:
							call, cost = Call{"rest", "ticker", All}, Cost{Weight: 80, Raw: 1}
						case 2:
							call, cost = timeCall, Cost{Weight: 1, Raw: 1}
						case 3:
							call, cost = dialCall, Cost{Weight: 2, Raw: 1, Connections: 1}
						}
						ticket, err := s.Acquire(ctx, call)
						if err != nil {
							return
						}
						time.Sleep(r.N(delay))
						switch r.IntN(12) {
						case 0: // it never got there
							time.Sleep(time.Second)
							ticket.Lost()
							continue
						case 1: // it got there, the reply did not
							m.serve(cost)
							time.Sleep(time.Second)
							ticket.Lost()
							continue
						case 2: // it is late, and we did not wait
							time.AfterFunc(time.Second, func() { m.serve(cost) })
							ticket.Lost()
							continue
						}
						reply := m.serve(cost)
						switch r.IntN(6) {
						case 0:
							reply.Used = nil
						case 1:
							reply.Server = 0
						case 2:
							reply.Server, reply.Unit = reply.Server/1e9*1e9, time.Second
						case 3:
							reply.Used = []Usage{{time.Minute, -1}}
						}
						time.Sleep(r.N(2 * delay))
						ticket.Done(reply)
						if r.IntN(200) == 0 {
							time.Sleep(r.N(3 * time.Minute))
						}
					}
				})
			}
			wg.Wait()
			violations, peak, over := m.result()
			if violations > 0 {
				t.Fatalf("seed %d: %d requests over the limits: %v", seed, violations, over)
			}
			if scarce == Weight && peak < 400 {
				t.Errorf("seed %d: at most %d of 600 a minute is used", seed, peak)
			}
		})
	}
}

// TestTurnOfMinute: a request that comes around the turn of the minute does not
// go until the minute has turned on the exchange for certain. The bounds of
// the clock are 400 ms apart here, and the request takes no time to land.
func TestTurnOfMinute(t *testing.T) {
	for early := -500 * time.Millisecond; early <= 500*time.Millisecond; early += 20 * time.Millisecond {
		synctest.Test(t, func(t *testing.T) {
			m := newModel(7*time.Hour, 0, weight1m)
			s := openSet(t, nil)
			time.Sleep(time.Second)
			ticket, err := s.Acquire(t.Context(), timeCall)
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(200 * time.Millisecond)
			reply := m.serve(Cost{Weight: 600})
			time.Sleep(200 * time.Millisecond)
			ticket.Done(reply)
			if err := s.SetLimits("rest", withRaw([]Window{weight1m})); err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Minute - time.Duration(int64(m.now())%int64(time.Minute)) - early)
			if _, err := do(t.Context(), s, m, depth(100), Cost{Weight: 5}, 0, 0); err != nil {
				t.Fatal(err)
			}
			if m.violations > 0 {
				t.Errorf("%v before the turn: over the limit", early)
			}
		})
	}
}

// TestStraddle: a request that may have landed in either of two minutes counts
// in both, unless the reply tells in which.
func TestStraddle(t *testing.T) {
	for _, c := range []struct {
		name   string
		lost   bool
		before time.Duration // how long before the turn the request leaves
		wait   time.Duration // and how long we wait for the reply
	}{
		{"a reply that does not tell", false, 100 * time.Millisecond, 200 * time.Millisecond},
		{"no reply", true, 100 * time.Millisecond, 200 * time.Millisecond},
		{"no reply before the turn, but it may land after", true, time.Second, 500 * time.Millisecond},
	} {
		synctest.Test(t, func(t *testing.T) {
			m := newModel(0, 0, weight1m)
			s := openSet(t, nil)
			begin(t, s, m)
			p := s.pools["request"]
			time.Sleep(time.Minute - time.Duration(int64(m.now())%int64(time.Minute)) - c.before)
			ticket, err := s.Acquire(t.Context(), depth(1000))
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(c.wait)
			if c.lost {
				ticket.Lost()
			} else {
				ticket.Done(Reply{Status: 200})
			}
			time.Sleep(time.Second)
			if ticket, err = s.Acquire(t.Context(), timeCall); err != nil {
				t.Fatal(err)
			}
			if used := p.windows[0].used; used != 51 {
				t.Errorf("%s: %d is used in the new minute, want 50 and 1", c.name, used)
			}
			ticket.Lost()
		})
	}
}

// TestTimeFromTheFuture: one reply with a wrong time does not spoil the count.
func TestTimeFromTheFuture(t *testing.T) {
	for _, wrong := range []time.Duration{time.Minute, time.Hour, 24 * time.Hour} {
		synctest.Test(t, func(t *testing.T) {
			m := newModel(0, 0, weight1m)
			s := openSet(t, nil)
			begin(t, s, m)
			ticket, err := s.Acquire(t.Context(), depth(100))
			if err != nil {
				t.Fatal(err)
			}
			reply := m.serve(Cost{Weight: 5})
			reply.Server += stamp.Time(wrong)
			ticket.Done(reply)

			start, weight := time.Now(), 0
			for time.Since(start) < 10*time.Minute {
				if _, err := do(t.Context(), s, m, depth(1000), Cost{Weight: 50}, 50*time.Millisecond, 50*time.Millisecond); err != nil {
					t.Fatal(err)
				}
				weight += 50
			}
			if m.violations > 0 || weight < 5500 {
				t.Errorf("%v ahead: %d of 6000 used in 10 minutes, %d over the limit", wrong, weight, m.violations)
			}
		})
	}
}

// TestRefund: a call that needs two pools and fails in the second gives back
// what it took from the first.
func TestRefund(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newModel(0, 0, weight1m)
		s := openSet(t, nil)
		begin(t, s, m)
		start := time.Now()
		for range 100 {
			if _, err := s.Acquire(t.Context(), Call{Host: "ws", Name: "heavy"}); err != ErrTooHeavy {
				t.Fatal(err)
			}
		}
		if _, err := do(t.Context(), s, m, depth(1000), Cost{Weight: 50}, 0, 0); err != nil || time.Since(start) > 0 {
			t.Errorf("%v after %v", err, time.Since(start))
		}
	})
}

// TestThroughput: the limit is not only kept, but used up.
func TestThroughput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newModel(-5*time.Hour, 0, weight1m)
		s := openSet(t, nil)
		begin(t, s, m)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
		defer cancel()
		weight := 0
		for {
			if _, err := do(ctx, s, m, depth(1000), Cost{Weight: 50, Raw: 1}, 100*time.Millisecond, 100*time.Millisecond); err != nil {
				break
			}
			weight += 50
		}
		if m.violations > 0 || weight < 5800 {
			t.Errorf("%d of 6000 used in 10 minutes, %d over the limits", weight, m.violations)
		}
	})
}

// TestOneAtATime: the second request waits for the reply to the first, and
// requests go in the order they came.
func TestOneAtATime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newModel(0, 0, weight1m)
		s := openSet(t, nil)
		begin(t, s, m)
		var mu sync.Mutex
		var order []int
		inFlight := 0
		var wg sync.WaitGroup
		for i := range 20 {
			wg.Go(func() {
				ticket, err := s.Acquire(t.Context(), depth(100))
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				order = append(order, i)
				if inFlight++; inFlight != 1 {
					t.Errorf("%d requests at a time", inFlight)
				}
				mu.Unlock()
				time.Sleep(time.Second)
				mu.Lock()
				inFlight--
				mu.Unlock()
				ticket.Done(m.serve(Cost{Weight: 5}))
				ticket.Lost() // does nothing
			})
			synctest.Wait()
		}
		wg.Wait()
		if !slices.IsSorted(order) || len(order) != 20 {
			t.Errorf("order %v", order)
		}
	})
}

// TestPoolsAreIndependent: a request on its way in one pool does not hold up
// another pool.
func TestPoolsAreIndependent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openSet(t, nil)
		begin(t, s, newModel(0, 0, weight1m))
		first, err := s.Acquire(t.Context(), depth(100))
		if err != nil {
			t.Fatal(err)
		}
		defer first.Lost()
		start := time.Now()
		second, err := s.Acquire(t.Context(), Call{Host: "rest", Name: "funding"})
		if err != nil || time.Since(start) > 0 {
			t.Fatalf("%v after %v", err, time.Since(start))
		}
		second.Done(Reply{Status: 200})
	})
}

func TestClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openSet(t, nil)
		if _, err := s.Acquire(t.Context(), depth(100)); err != ErrClosed {
			t.Errorf("before the limits: %v", err)
		}
		// A dial takes handshake first; it must be given back.
		for range 100 {
			if _, err := s.Acquire(t.Context(), dialCall); err != ErrClosed {
				t.Fatalf("dial before the limits: %v", err)
			}
		}
		m := newModel(0, 0, weight1m)
		begin(t, s, m)
		if _, err := do(t.Context(), s, m, dialCall, Cost{Weight: 2}, 0, 0); err != nil {
			t.Errorf("after the limits: %v", err)
		}
	})
}

// TestExhausted: whoever cannot be served in time hears it at once, the one
// that holds the pool, those already in the queue and those who come later.
func TestExhausted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newModel(0, 0, weight1m)
		s := openSet(t, nil)
		begin(t, s, m)
		for range 11 {
			if _, err := do(t.Context(), s, m, depth(1000), Cost{Weight: 50}, 0, 0); err != nil {
				t.Fatal(err)
			}
		}
		short := func() (time.Duration, error) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			start := time.Now()
			ticket, err := s.Acquire(ctx, depth(1000))
			if err == nil {
				ticket.Lost()
			}
			return time.Since(start), err
		}
		if d, err := short(); err != ErrExhausted || d > 0 {
			t.Errorf("the holder: %v after %v", err, d)
		}

		// One goes out for a second; behind it, one that can wait and one that cannot.
		ticket, err := s.Acquire(t.Context(), timeCall)
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Go(func() {
			if _, err := do(t.Context(), s, m, depth(1000), Cost{Weight: 50}, 0, 0); err != nil {
				t.Errorf("the patient one: %v", err)
			}
		})
		synctest.Wait()
		wg.Go(func() {
			if d, err := short(); err != ErrExhausted || d != time.Second {
				t.Errorf("in the queue: %v after %v", err, d)
			}
		})
		synctest.Wait()
		time.Sleep(time.Second)
		ticket.Done(m.serve(Cost{Weight: 1}))
		synctest.Wait()
		if d, err := short(); err != ErrExhausted || d > 0 {
			t.Errorf("a late one: %v after %v", err, d)
		}
		wg.Wait()
		if m.violations > 0 {
			t.Error("over the limit")
		}
	})
}

// TestCancel: a cancelled request leaves the queue, or gives the pool back.
func TestCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newModel(0, 0, weight1m)
		s := openSet(t, nil)
		begin(t, s, m)
		for round := range 50 {
			ticket, err := s.Acquire(t.Context(), depth(100))
			if err != nil {
				t.Fatal(round, err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			var wg sync.WaitGroup
			for range 3 {
				wg.Go(func() {
					if ticket, err := s.Acquire(ctx, depth(100)); err == nil {
						ticket.Done(Reply{Status: 200})
					} else if !errors.Is(err, context.Canceled) {
						t.Error(err)
					}
				})
			}
			synctest.Wait()
			// At the same moment.
			go cancel()
			ticket.Done(m.serve(Cost{Weight: 5}))
			wg.Wait()
			time.Sleep(time.Minute)
		}
		if _, err := s.Acquire(canceled(t), depth(100)); !errors.Is(err, context.Canceled) {
			t.Errorf("cancelled before: %v", err)
		}
	})
}

func canceled(t *testing.T) context.Context {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	return ctx
}

func TestTooManyAndBan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newModel(time.Hour, 0, weight1m)
		s := openSet(t, nil)
		begin(t, s, m)
		answer := func(r Reply) {
			t.Helper()
			ticket, err := s.Acquire(t.Context(), depth(100))
			if err != nil {
				t.Fatal(err)
			}
			ticket.Done(r)
		}
		wait := func() time.Duration {
			t.Helper()
			start := time.Now()
			ticket, err := s.Acquire(t.Context(), depth(100))
			if err != nil {
				t.Fatal(err)
			}
			ticket.Done(Reply{Status: 200})
			return time.Since(start)
		}

		answer(Reply{Status: 429, RetryAfter: 7 * time.Second})
		if d := wait(); d != 7*time.Second {
			t.Errorf("Retry-After of 7 s: waited %v", d)
		}
		answer(Reply{Status: 429, RetryAt: m.now() + 9e9})
		if d := wait(); d < 9*time.Second || d > 10*time.Second {
			t.Errorf("retryAfter in 9 s: waited %v", d)
		}
		answer(Reply{Status: 429})
		if d := wait(); d != defaultPause {
			t.Errorf("429 that says nothing: waited %v", d)
		}

		// A ban stops every pool and everybody in the queues.
		ticket, err := s.Acquire(t.Context(), depth(100))
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for range 3 {
			wg.Go(func() {
				if _, err := s.Acquire(t.Context(), depth(100)); !errors.Is(err, ErrBanned) {
					t.Errorf("in the queue: %v", err)
				}
			})
		}
		synctest.Wait()
		ticket.Done(Reply{Status: 418, RetryAfter: 2 * time.Minute})
		wg.Wait()
		if _, err := s.Acquire(t.Context(), Call{Host: "rest", Name: "funding"}); !errors.Is(err, ErrBanned) {
			t.Errorf("another pool: %v", err)
		}
		time.Sleep(2*time.Minute + banMargin)
		wait()

		// A ban that does not say how long it is lasts for the shortest one.
		answer(Reply{Status: 418})
		time.Sleep(defaultBan - time.Second)
		if _, err := s.Acquire(t.Context(), depth(100)); !errors.Is(err, ErrBanned) {
			t.Errorf("a ban that says nothing: %v", err)
		}
		time.Sleep(time.Second)
		wait()
	})
}

// TestBanLasts: a ban lasts as long as the exchange says, whichever way it says
// it, and even if the ban is the first thing we hear from it: the process may
// have been started anew because of the ban.
func TestBanLasts(t *testing.T) {
	const long = 71 * time.Hour
	for _, c := range []struct {
		name  string
		reply func(m *model) Reply
		want  time.Duration
	}{
		{"for how long", func(m *model) Reply { return Reply{RetryAfter: long} }, long},
		{"until when", func(m *model) Reply {
			return Reply{Server: m.now() / 1e6 * 1e6, Unit: time.Millisecond, RetryAt: m.now() + stamp.Time(long)}
		}, long},
		{"until when, with the time in seconds", func(m *model) Reply {
			return Reply{Server: m.now() / 1e9 * 1e9, Unit: time.Second, RetryAt: m.now() + stamp.Time(long)}
		}, long},
		{"both", func(m *model) Reply {
			return Reply{RetryAfter: time.Hour, Server: m.now(), Unit: 1, RetryAt: m.now() + stamp.Time(long)}
		}, long},
		{"nothing", func(m *model) Reply { return Reply{} }, defaultBan},
		{"until when, but the time is not known", func(m *model) Reply { return Reply{RetryAt: m.now() + stamp.Time(long)} }, defaultBan},
	} {
		synctest.Test(t, func(t *testing.T) {
			m := newModel(5*time.Hour, 0, weight1m)
			s := openSet(t, nil)
			ticket, err := s.Acquire(t.Context(), timeCall)
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(100 * time.Millisecond)
			reply := c.reply(m)
			reply.Status = 418
			ends := time.Now().Add(c.want)
			time.Sleep(100 * time.Millisecond)
			ticket.Done(reply)

			_, err = s.Acquire(t.Context(), timeCall)
			ban, ok := errors.AsType[*BanError](err)
			if !ok || !errors.Is(err, ErrBanned) {
				t.Fatalf("%s: %v", c.name, err)
			}
			// Never early; late by the margin and by how far the clocks may
			// diverge in three days.
			if late := ban.Until.Sub(ends); late < 0 || late > 5*time.Minute {
				t.Errorf("%s: the ban ends %v after it does", c.name, late)
			}
			if late := ban.Until.Sub(ends); c.want == long && late < banMargin {
				t.Errorf("%s: the ban ends %v after it does, that may be too early", c.name, late)
			}
			time.Sleep(time.Until(ban.Until) - time.Millisecond)
			if _, err := s.Acquire(t.Context(), timeCall); !errors.Is(err, ErrBanned) {
				t.Errorf("%s: before the end: %v", c.name, err)
			}
			time.Sleep(time.Millisecond)
			if ticket, err = s.Acquire(t.Context(), timeCall); err != nil {
				t.Fatalf("%s: after the end: %v", c.name, err)
			}
			ticket.Lost()
		})
	}
	if text := (&BanError{time.Now().Add(90 * time.Minute)}).Error(); text != "pool: the exchange has banned this address for 1h30m0s more" {
		t.Error(text)
	}
}

// TestForeign: other processes of the same IP use the limit, too. The replies
// tell, and we make room.
func TestForeign(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newModel(0, 0, weight1m)
		s := openSet(t, func(c *Config) { c.Reserve = 0.2 })
		begin(t, s, m)
		ours := 0
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
		defer cancel()
		var other sync.WaitGroup
		defer other.Wait()
		other.Go(func() {
			for ctx.Err() == nil {
				m.serve(Cost{Weight: 10})
				time.Sleep(2 * time.Second)
			}
		})
		for {
			r, err := do(ctx, s, m, depth(500), Cost{Weight: 25}, 100*time.Millisecond, 100*time.Millisecond)
			if err != nil {
				break
			}
			if r.Status != 200 {
				t.Fatal("over the limit")
			}
			ours += 25
		}
		if ours < 1500 {
			t.Errorf("only %d of ours went through", ours)
		}
	})
}

// TestParallel: a pool that lets several requests be on their way at a time
// lets no more than that, keeps the order, and counts those on their way.
func TestParallel(t *testing.T) {
	const (
		parallel = 8
		limit    = 20
	)
	open := func(t *testing.T) *Set {
		return openSet(t, func(c *Config) {
			c.Weights = []byte(`{"ws": {"dial": {"charges": [{"pool": "handshake", "connections": 1}]}}}`)
			c.Limits = fmt.Appendf(nil, `{"pools": {"handshake": {"usage": "none", "fixed": true, "parallel": %d, "windows": [{"kind": "connections", "every": "5m", "limit": %d, "sliding": true}]}},
				"hosts": {"ws": {"socket": {"lifetime": "24h"}}}}`, parallel, limit)
		})
	}
	for seed := range uint64(300) {
		synctest.Test(t, func(t *testing.T) {
			r := rand.New(rand.NewPCG(seed, 8))
			s := open(t)
			m := newModel(0, 0, Window{Kind: Connections, Every: 5 * time.Minute, Limit: limit, Sliding: true})
			var mu sync.Mutex
			var order []int
			away, most := 0, 0
			var wg sync.WaitGroup
			for i := range 70 {
				there, back, lost := r.N(3*time.Second), r.N(3*time.Second), r.IntN(5) == 0
				ctx, cancel := context.WithCancel(t.Context())
				if r.IntN(10) == 0 {
					time.AfterFunc(r.N(20*time.Minute), cancel)
				}
				wg.Go(func() {
					defer cancel()
					ticket, err := s.Dial(ctx, "ws")
					if err != nil {
						if err != context.Canceled {
							t.Error(err)
						}
						return
					}
					mu.Lock()
					order = append(order, i)
					away++
					most = max(most, away)
					mu.Unlock()
					time.Sleep(there)
					m.serve(Cost{Connections: 1})
					mu.Lock()
					away--
					mu.Unlock()
					if lost {
						ticket.Lost()
						return
					}
					time.Sleep(back)
					ticket.Done(Reply{Status: 101})
				})
				synctest.Wait()
				if r.IntN(20) == 0 {
					time.Sleep(r.N(4 * time.Minute))
				}
			}
			wg.Wait()
			// Two that are let in at the same moment may write themselves down
			// in any order.
			sorted := true
			for i := range order[1:] {
				sorted = sorted && order[i+1] > order[i]-parallel
			}
			if violations, _, _ := m.result(); violations > 0 || most > parallel || most < 2 || !sorted {
				t.Errorf("seed %d: %d violations, %d at a time, order %v", seed, violations, most, order)
			}
			if p := s.pools["handshake"]; p.busy || p.away != 0 || p.full || p.windows[0].away != 0 {
				t.Errorf("seed %d: in the end busy %v, %d away, full %v, %d charged", seed, p.busy, p.away, p.full, p.windows[0].away)
			}
		})
	}
	synctest.Test(t, func(t *testing.T) {
		s := open(t)
		start := time.Now()
		var wg sync.WaitGroup
		for range limit {
			wg.Go(func() {
				ticket, err := s.Dial(t.Context(), "ws")
				if err != nil {
					t.Error(err)
					return
				}
				time.Sleep(time.Second)
				ticket.Done(Reply{Status: 101})
			})
		}
		wg.Wait()
		if took := time.Since(start); took != 3*time.Second {
			t.Errorf("%d handshakes of a second take %v", limit, took)
		}
		// The room of the window is taken by those on their way: the limit has
		// become as low as that.
		time.Sleep(6 * time.Minute)
		var tickets []*Ticket
		for range 4 {
			ticket, err := s.Dial(t.Context(), "ws")
			if err != nil {
				t.Fatal(err)
			}
			tickets = append(tickets, ticket)
		}
		s.pools["handshake"].limit([]Window{{Kind: Connections, Every: 5 * time.Minute, Limit: 4, Sliding: true}})
		wg.Go(func() {
			ticket, err := s.Dial(t.Context(), "ws")
			if err != nil {
				t.Error(err)
				return
			}
			ticket.Done(Reply{Status: 101})
		})
		start = time.Now()
		time.Sleep(time.Second)
		for _, ticket := range tickets {
			ticket.Done(Reply{Status: 101})
		}
		wg.Wait()
		if took := time.Since(start); took < 5*time.Minute+time.Second {
			t.Errorf("a fifth connection after %v", took)
		}
	})
}
