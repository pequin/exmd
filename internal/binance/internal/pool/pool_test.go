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
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
// of connections, with one request at a time and with ten.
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
			workers := uint64(6)
			if seed/6%2 == 1 {
				workers, limits = 16, severalAtATime(limits)
				if seed/12%2 == 1 {
					delay = 3 * time.Second // replies overtake one another by far
				}
			}
			// Some of the minute may be used by the process that ran before.
			m.serve(Cost{Weight: r.IntN(500)})
			s := openSet(t, func(c *Config) { c.Limits = []byte(limits) })
			begin(t, s, m)

			ctx, cancel := context.WithTimeout(t.Context(), 21*time.Minute)
			defer cancel()
			var wg sync.WaitGroup
			for i := range workers {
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

// severalAtATime lets the pool of requests have ten on their way.
func severalAtATime(limits string) string {
	return strings.Replace(limits, `"request":   {"usage": "reply",`, `"request":   {"usage": "reply", "parallel": 10,`, 1)
}

func openSeveral(t testing.TB) *Set {
	return openSet(t, func(c *Config) { c.Limits = []byte(severalAtATime(testLimits)) })
}

// leave sends requests off one by one, all at this moment, each alone if it
// has to be measured first.
func leave(t *testing.T, s *Set, m *model, calls ...Call) (tickets []*Ticket) {
	t.Helper()
	for _, call := range calls {
		ticket, err := s.Acquire(t.Context(), call)
		if err != nil {
			t.Fatal(err)
		}
		tickets = append(tickets, ticket)
	}
	return tickets
}

// know measures the weights, so that later no call has to go alone.
func know(t *testing.T, s *Set, m *model, calls map[Call]int) {
	t.Helper()
	for call, weight := range calls {
		if _, err := do(t.Context(), s, m, call, Cost{Weight: weight, Raw: 1}, 10*time.Millisecond, 10*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
}

// toTurn sleeps until so long before the next minute of the exchange.
func toTurn(m *model, before time.Duration) {
	time.Sleep(time.Minute - time.Duration(int64(m.now())%int64(time.Minute)) - before)
}

// TestOutOfOrder: a reply that comes late does not lower the count, and
// requests on their way stay counted.
func TestOutOfOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newModel(0, 0, weight1m)
		s := openSeveral(t)
		begin(t, s, m)
		know(t, s, m, map[Call]int{depth(1000): 50})
		p := s.pools["request"]
		tickets := leave(t, s, m, depth(1000), depth(1000), depth(1000), depth(1000)) // 51 is used already
		var replies []Reply
		for range 3 {
			time.Sleep(10 * time.Millisecond)
			replies = append(replies, m.serve(Cost{Weight: 50}))
		}
		want := func(what string, used int) {
			t.Helper()
			if p.windows[0].used != used {
				t.Errorf("%s: %d is used, want %d", what, p.windows[0].used, used)
			}
		}
		want("four on their way", 251)
		tickets[2].Done(replies[2])
		want("the last reply came first", 201+150) // nobody knows whether the other three are in 201
		tickets[0].Done(replies[0])
		want("then the first", 201+100)
		tickets[1].Done(replies[1])
		want("then the second", 201+50)
		time.Sleep(10 * time.Millisecond)
		m.serve(Cost{Weight: 7}) // somebody else
		tickets[3].Done(m.serve(Cost{Weight: 50}))
		want("then the one that knows of all", 258)
	})
}

// TestUntold: a request that ends without a count stays counted until a reply
// to a request that left after it.
func TestUntold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newModel(0, 0, weight1m)
		s := openSeveral(t)
		begin(t, s, m)
		know(t, s, m, map[Call]int{depth(1000): 50})
		p := s.pools["request"]
		tickets := leave(t, s, m, depth(1000), depth(1000))
		time.Sleep(10 * time.Millisecond)
		early := m.serve(Cost{Weight: 50}) // does not know of the other
		silent := m.serve(Cost{Weight: 50})
		silent.Used = nil
		tickets[1].Done(silent)
		tickets[0].Done(early)
		if used := p.windows[0].used; used != 151 {
			t.Errorf("%d is used, want 151", used)
		}
		time.Sleep(10 * time.Millisecond)
		know(t, s, m, map[Call]int{depth(1000): 50})
		if used := p.windows[0].used; used != 201 || len(p.windows[0].missing) != 0 {
			t.Errorf("%d is used, want 201; missing %v", used, p.windows[0].missing)
		}
	})
}

// TestStale: a reply of the last minute comes after one of this minute. It
// neither turns the window back nor changes what is used.
func TestStale(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newModel(0, 0, weight1m)
		s := openSeveral(t)
		begin(t, s, m)
		know(t, s, m, map[Call]int{depth(1000): 50, depth(500): 25})
		p := s.pools["request"]
		toTurn(m, 100*time.Millisecond)
		m.serve(Cost{Weight: 400})
		tickets := leave(t, s, m, depth(1000), depth(500))
		time.Sleep(50 * time.Millisecond)
		old := m.serve(Cost{Weight: 50})
		time.Sleep(100 * time.Millisecond)
		fresh := m.serve(Cost{Weight: 25})
		time.Sleep(50 * time.Millisecond)
		tickets[1].Done(fresh)
		index := p.windows[0].index
		tickets[0].Done(old)
		if w := p.windows[0]; w.index != index || w.told[index] != 25 || w.used > 75 {
			t.Errorf("interval %d, was %d; told %v, used %d", w.index, index, w.told, w.used)
		}
		time.Sleep(10 * time.Millisecond)
		know(t, s, m, map[Call]int{depth(1000): 50})
		if used := p.windows[0].used; used != 75 {
			t.Errorf("%d is used in the new minute, want 75", used)
		}
	})
}

// TestNearTurn: a reply that comes after the turn of the minute, but speaks of
// the last one, leaves its request in both: the machine that counts may be
// ahead of the one that writes the time. A count that does not tell its minute
// is of the last one if it goes on from there, and may else be of either.
func TestNearTurn(t *testing.T) {
	for _, c := range []struct {
		name  string
		reply func(r *Reply)
		want  int // used in the new minute, before the next reply
	}{
		{"with a count", func(*Reply) {}, 51},
		{"without a count", func(r *Reply) { r.Used = nil }, 51},
		{"a count without a time that goes on", func(r *Reply) { r.Server = 0; r.Used[0].Count = 52 }, 51},
		{"a count without a time that does not", func(r *Reply) { r.Server = 0; r.Used[0].Count = 51 }, 52},
	} {
		synctest.Test(t, func(t *testing.T) {
			m := newModel(0, 0, weight1m)
			s := openSeveral(t)
			begin(t, s, m)
			know(t, s, m, map[Call]int{depth(1000): 50, timeCall: 1})
			toTurn(m, 50*time.Millisecond)
			slow := leave(t, s, m, depth(1000))[0]
			reply := m.serve(Cost{Weight: 50})
			time.Sleep(200 * time.Millisecond)
			c.reply(&reply)
			slow.Done(reply)
			leave(t, s, m, timeCall)
			if used := s.pools["request"].windows[0].used; used != c.want {
				t.Errorf("%s: %d is used in the new minute, want %d", c.name, used, c.want)
			}
		})
	}
}

// TestTurnUntold: when the minute turns, a reply that does not tell the time
// holds nobody up, however much of the last minute was used.
func TestTurnUntold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newModel(0, 0, weight1m)
		s := openSet(t, nil)
		begin(t, s, m)
		toTurn(m, 2*time.Second)
		m.serve(Cost{Weight: weight1m.Limit - 100})
		know(t, s, m, map[Call]int{timeCall: 1})
		toTurn(m, 100*time.Millisecond)
		slow := leave(t, s, m, depth(1000))[0]
		reply := m.serve(Cost{Weight: 50, Raw: 1})
		reply.Server = 0
		time.Sleep(200 * time.Millisecond)
		slow.Done(reply)
		start := time.Now()
		know(t, s, m, map[Call]int{depth(1000): 50})
		if took := time.Since(start); took > time.Second {
			t.Errorf("the next request took %v", took)
		}
	})
}

// TestTurnUnknown: as above, but nothing is known of the count of the last
// minute, so this one may be of either.
func TestTurnUnknown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newModel(0, 0, weight1m)
		s := openSet(t, nil)
		begin(t, s, m)
		toTurn(m, 0)
		toTurn(m, 100*time.Millisecond)
		m.serve(Cost{Weight: 400}) // of others
		slow := leave(t, s, m, depth(1000))[0]
		reply := m.serve(Cost{Weight: 50, Raw: 1})
		reply.Server = 0
		time.Sleep(200 * time.Millisecond)
		slow.Done(reply)
		leave(t, s, m, timeCall)
		if used := s.pools["request"].windows[0].used; used < 450 {
			t.Errorf("%d is used in the new minute, want 450 at least", used)
		}
	})
}

// TestUnused: a right that is given back costs nothing.
func TestUnused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newModel(0, 0, weight1m)
		s := openSet(t, nil)
		begin(t, s, m)
		before := s.pools["request"].windows[0].used
		for range 100 {
			ticket, err := s.Acquire(t.Context(), depth(1000))
			if err != nil {
				t.Fatal(err)
			}
			ticket.Unused()
			ticket.Lost() // does nothing now
		}
		if used := s.pools["request"].windows[0].used; used != before {
			t.Errorf("%d is used, was %d", used, before)
		}
	})
}

// TestAfterTurn: what leaves after the turn is of the new minute, even if the
// count is higher than that of the last one.
func TestAfterTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newModel(0, 0, weight1m)
		s := openSet(t, nil)
		begin(t, s, m)
		toTurn(m, -time.Second)
		m.serve(Cost{Weight: 400}) // of others
		ticket := leave(t, s, m, depth(1000))[0]
		reply := m.serve(Cost{Weight: 50, Raw: 1})
		reply.Server = 0
		time.Sleep(100 * time.Millisecond)
		ticket.Done(reply)
		if used := s.pools["request"].windows[0].used; used != 450 {
			t.Errorf("%d is used, want 450", used)
		}
	})
}

// TestCheck: under a load that never pauses and never meets the limit, a new
// weight is found in an hour and a few seconds.
func TestCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		wide := Window{Kind: Weight, Every: time.Minute, Limit: 60000}
		m := newModel(0, 0, wide)
		var log collector
		s := openSet(t, func(c *Config) { c.Limits, c.Log = []byte(severalAtATime(testLimits)), slog.New(&log) })
		if _, err := do(t.Context(), s, m, timeCall, Cost{Weight: 1}, 0, 0); err != nil {
			t.Fatal(err)
		}
		s.pools["request"].limit([]Window{wide})
		log.changes()
		var cost atomic.Int64
		cost.Store(5)
		ctx, cancel := context.WithTimeout(t.Context(), 61*time.Minute)
		defer cancel()
		var wg sync.WaitGroup
		for i := range uint64(9) {
			wg.Go(func() {
				r := rand.New(rand.NewPCG(3, i))
				for ctx.Err() == nil {
					ticket, err := s.Acquire(ctx, depth(100))
					if err != nil {
						return
					}
					time.Sleep(time.Second/2 + r.N(time.Second))
					reply := m.serve(Cost{Weight: int(cost.Load())})
					time.Sleep(time.Second/2 + r.N(time.Second))
					ticket.Done(reply)
				}
			})
		}
		time.Sleep(time.Minute)
		cost.Store(4)
		wg.Wait()
		if c := log.changes(); len(c) != 1 || c[0].New != 4 {
			t.Errorf("changes: %v", c)
		}
	})
}

// TestDue: a call is to be measured at first, then once an hour, and again at
// once while a new weight is not certain. If replies do not tell, five tries an
// hour are enough.
func TestDue(t *testing.T) {
	s := openSet(t, nil)
	now := time.Now()
	due := func(want bool, what string) {
		t.Helper()
		if got := s.weights.due(depth(100), now); got != want {
			t.Errorf("%s: due %v", what, got)
		}
	}
	due(true, "at first")
	s.weights.measured(depth(100), 5, now)
	now = now.Add(checkEvery - 1)
	due(false, "within the hour")
	now = now.Add(1)
	due(true, "in an hour")
	s.weights.measured(depth(100), 4, now)
	due(true, "after a new weight")
	s.weights.measured(depth(100), 4, now)
	due(false, "once it is certain")
	now = now.Add(checkEvery)
	for range checkTries {
		due(true, "nothing is told")
	}
	due(false, "after five tries")
	now = now.Add(checkEvery)
	due(true, "an hour after them")
}

// TestRoom: a request that has no room only because others are on their way
// waits for them, not for the next minute, and is not refused.
func TestRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newModel(0, 0, weight1m)
		s := openSeveral(t)
		begin(t, s, m)
		know(t, s, m, map[Call]int{depth(1000): 50})
		toTurn(m, -time.Second) // a new minute: this weight of somebody else is not taken for ours
		m.serve(Cost{Weight: 400})
		know(t, s, m, map[Call]int{depth(1000): 50}) // 450
		tickets := leave(t, s, m, depth(1000), depth(1000))
		time.Sleep(10 * time.Millisecond)
		m.serve(Cost{Weight: 50})
		tickets[1].Done(m.serve(Cost{Weight: 50})) // 550, and 600 by our count
		var got error
		start, took := time.Now(), time.Duration(0)
		var wg sync.WaitGroup
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var ticket *Ticket
			if ticket, got = s.Acquire(ctx, depth(1000)); got == nil {
				took = time.Since(start)
				ticket.Done(m.serve(Cost{Weight: 50}))
			}
		})
		time.Sleep(time.Second)
		tickets[0].Done(Reply{Status: 200, Server: m.now(), Unit: 1, Used: []Usage{{time.Minute, 500}}})
		wg.Wait()
		if got != nil || took != time.Second || m.violations > 0 {
			t.Errorf("%v after %v, %d over the limit", got, took, m.violations)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		start = time.Now()
		if _, err := s.Acquire(ctx, depth(1000)); err != ErrExhausted || time.Since(start) > 0 {
			t.Errorf("no room for certain: %v after %v", err, time.Since(start))
		}
	})
}

// TestAlone: a weight is measured by a request that goes alone, once an hour,
// and never by one of several. A weight that the exchange has changed is found
// under full load; the weights that it has not changed stay.
func TestAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newModel(0, 0, Window{Kind: Weight, Every: time.Minute, Limit: 6000})
		var log collector
		s := openSet(t, func(c *Config) {
			c.Limits, c.Log = []byte(severalAtATime(strings.ReplaceAll(testLimits, `"limit": 700`, `"limit": 100000`))), slog.New(&log)
		})
		if _, err := do(t.Context(), s, m, timeCall, Cost{Weight: 1}, 0, 0); err != nil {
			t.Fatal(err)
		}
		if err := s.SetLimits("rest", []Window{m.windows[0], {Kind: Raw, Every: 5 * time.Minute, Limit: 100000}}); err != nil {
			t.Fatal(err)
		}
		log.changes() // of the limits
		var mu sync.Mutex
		real := map[Call]int{depth(100): 5, depth(500): 25, depth(1000): 50}
		away, most, single := 0, 0, 0
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Hour)
		defer cancel()
		var wg sync.WaitGroup
		for i := range 16 {
			wg.Go(func() {
				r := rand.New(rand.NewPCG(1, uint64(i)))
				for ctx.Err() == nil {
					call := depth([]int{100, 500, 1000}[r.IntN(3)])
					ticket, err := s.Acquire(ctx, call)
					if err != nil {
						return
					}
					mu.Lock()
					away++
					most = max(most, away)
					p := ticket.holds[0].pool
					p.mu.Lock()
					if p.full && away == 1 {
						single++
					}
					p.mu.Unlock()
					cost := real[call]
					mu.Unlock()
					time.Sleep(r.N(300 * time.Millisecond))
					reply := m.serve(Cost{Weight: cost})
					time.Sleep(r.N(300 * time.Millisecond))
					mu.Lock()
					away--
					mu.Unlock()
					ticket.Done(reply)
				}
			})
		}
		time.Sleep(90 * time.Minute)
		if c := log.changes(); len(c) > 0 {
			t.Errorf("nothing has changed, but %v", c)
		}
		mu.Lock()
		real[depth(1000)] = 40
		mu.Unlock()
		wg.Wait()
		if c := log.changes(); len(c) != 1 || c[0] != (Change{File: weightsFile, Name: "rest/depth/1000", Old: 50, New: 40}) {
			t.Errorf("changes: %v", c)
		}
		if most != 10 || single < 9 || single > 100 {
			t.Errorf("%d at a time, %d alone in three hours", most, single)
		}
		if m.violations > 0 {
			t.Errorf("%d over the limit", m.violations)
		}
	})
}

// TestSeveralThroughput: ten at a time are ten times as fast, also with a wrong
// time in between, and the limit is used up.
func TestSeveralThroughput(t *testing.T) {
	for _, c := range []struct {
		name  string
		wrong time.Duration
		cost  int
		call  Call
		least int // of 10 minutes
	}{
		{"light requests", 0, 1, timeCall, 5500},
		{"heavy requests", 0, 50, depth(1000), 5400},
		{"a time from the future", time.Hour, 50, depth(1000), 4700},
		{"a time from the next minute", time.Minute, 50, depth(1000), 4700},
		{"a time from the past", -time.Hour, 50, depth(1000), 4700},
		{"a time from the last minute", -time.Minute, 50, depth(1000), 4700},
	} {
		synctest.Test(t, func(t *testing.T) {
			m := newModel(3*time.Hour, 0, weight1m)
			s := openSeveral(t)
			begin(t, s, m)
			s.pools["request"].limit([]Window{weight1m})
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
			defer cancel()
			var mu sync.Mutex
			weight, n := 0, 0
			var wg sync.WaitGroup
			for i := range 12 {
				wg.Go(func() {
					r := rand.New(rand.NewPCG(7, uint64(i)))
					for {
						ticket, err := s.Acquire(ctx, c.call)
						if err != nil {
							return
						}
						time.Sleep(100*time.Millisecond + r.N(60*time.Millisecond))
						reply := m.serve(Cost{Weight: c.cost})
						mu.Lock()
						weight += c.cost
						if n++; n == 30 {
							reply.Server += stamp.Time(c.wrong)
						}
						mu.Unlock()
						time.Sleep(100*time.Millisecond + r.N(60*time.Millisecond))
						ticket.Done(reply)
					}
				})
			}
			wg.Wait()
			if m.violations > 0 || weight < c.least {
				t.Errorf("%s: %d of 6000 used in 10 minutes, %d over the limit", c.name, weight, m.violations)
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
		if err := s.Banned(); !errors.Is(err, ErrBanned) {
			t.Errorf("Banned: %v", err)
		}
		time.Sleep(2*time.Minute + banMargin)
		if err := s.Banned(); err != nil {
			t.Errorf("Banned after the ban: %v", err)
		}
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
					ticket, err := s.Dial(ctx, "ws", nil)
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
			for i, n := range slices.Sorted(slices.Values(order)) {
				at := slices.Index(order, n)
				sorted = sorted && at < i+parallel && at > i-parallel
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
				ticket, err := s.Dial(t.Context(), "ws", nil)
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
			ticket, err := s.Dial(t.Context(), "ws", nil)
			if err != nil {
				t.Fatal(err)
			}
			tickets = append(tickets, ticket)
		}
		s.pools["handshake"].limit([]Window{{Kind: Connections, Every: 5 * time.Minute, Limit: 4, Sliding: true}})
		wg.Go(func() {
			ticket, err := s.Dial(t.Context(), "ws", nil)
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

// TestLater: whoever can wait lets others go first, also when it has waited for
// longer, holds the pool already, or changes its mind; and it leaves a tenth of
// the limit to them.
func TestLater(t *testing.T) {
	type rig struct {
		p  *pool
		mu sync.Mutex
		in []string // who has got it, in order
	}
	open := func(limit int) *rig {
		return &rig{p: newPool("dial", []Window{{Kind: Connections, Every: time.Minute, Limit: limit, Sliding: true}}, 0, false, true, 1)}
	}
	dial := func(t *testing.T, r *rig, name string, later func() bool) {
		go func() {
			h, err := r.p.acquire(t.Context(), Cost{Connections: 1}, false, false, later)
			if err != nil {
				return
			}
			r.mu.Lock()
			r.in = append(r.in, name)
			r.mu.Unlock()
			time.Sleep(100 * time.Millisecond)
			h.done(time.Now(), &Reply{Status: 101})
		}()
		synctest.Wait()
	}
	see := func(t *testing.T, r *rig, when string, want ...string) {
		t.Helper()
		synctest.Wait()
		r.mu.Lock()
		defer r.mu.Unlock()
		if !slices.Equal(r.in, want) {
			t.Errorf("%s: %v, want %v", when, r.in, want)
		}
	}
	yes := func() bool { return true }

	t.Run("queue", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := open(100)
			dial(t, r, "a", nil)
			dial(t, r, "late 1", yes)
			dial(t, r, "late 2", yes)
			dial(t, r, "b", nil)
			dial(t, r, "c", func() bool { return false })
			time.Sleep(time.Second)
			see(t, r, "all", "a", "b", "c", "late 1", "late 2")
		})
	})
	t.Run("holder", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := open(20)
			var want []string
			for range 18 {
				dial(t, r, "late", yes)
				time.Sleep(200 * time.Millisecond)
				want = append(want, "late")
			}
			dial(t, r, "late 1", yes) // it holds the pool and waits for the window
			dial(t, r, "late 2", yes)
			time.Sleep(5 * time.Second)
			see(t, r, "a tenth is left", want...)
			dial(t, r, "a", nil)
			see(t, r, "at once", append(want, "a")...)
			dial(t, r, "b", nil)
			dial(t, r, "c", nil)
			time.Sleep(time.Second)
			see(t, r, "all that the limit lets", append(want, "a", "b")...)
			time.Sleep(time.Minute)
			see(t, r, "all", append(want, "a", "b", "c", "late 1", "late 2")...)
		})
	})
	t.Run("changes", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := open(20)
			var want []string
			for range 18 {
				dial(t, r, "late", yes)
				time.Sleep(200 * time.Millisecond)
				want = append(want, "late")
			}
			var urgent atomic.Bool
			dial(t, r, "late 1", yes)
			dial(t, r, "late 2", func() bool { return !urgent.Load() })
			time.Sleep(5 * time.Second)
			see(t, r, "before", want...)
			urgent.Store(true)
			time.Sleep(turning)
			see(t, r, "after", append(want, "late 2")...)
			time.Sleep(2 * time.Minute)
			see(t, r, "all", append(want, "late 2", "late 1")...)
		})
	})
	t.Run("gives up", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := open(1)
			dial(t, r, "a", nil)
			time.Sleep(time.Second)
			ctx, cancel := context.WithCancel(t.Context())
			over := make(chan error)
			go func() {
				_, err := r.p.acquire(ctx, Cost{Connections: 1}, false, false, yes)
				over <- err
			}()
			synctest.Wait()
			dial(t, r, "b", nil) // has taken the pool from it
			cancel()
			if err := <-over; err != context.Canceled {
				t.Error(err)
			}
			time.Sleep(2 * time.Minute)
			see(t, r, "the pool goes on", "a", "b")
			dial(t, r, "c", nil)
			see(t, r, "the pool goes on", "a", "b", "c")
			time.Sleep(time.Second)
		})
	})
}

// TestDialRoom: whether a connection that can wait would have to.
func TestDialRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openSet(t, nil)
		if s.Room("ws") {
			t.Error("room before the limits are known")
		}
		begin(t, s, newModel(0, 0, weight1m))
		limit := s.pools["handshake"].windows[0].Limit
		for i := range limit {
			want := i < limit-int(float64(limit)*kept)
			if got := s.Room("ws"); got != want {
				t.Fatalf("after %d connections of %d: %v", i, limit, got)
			}
			ticket, err := s.Dial(t.Context(), "ws", nil)
			if err != nil {
				t.Fatal(err)
			}
			ticket.Done(Reply{Status: 101})
		}
		time.Sleep(5 * time.Minute)
		if !s.Room("ws") || !s.Room("nope") {
			t.Error("no room in a new window, or on a host that is not known")
		}
	})
}
