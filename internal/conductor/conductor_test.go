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

package conductor

import (
	"bytes"
	"log/slog"
	"maps"
	"math"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type logs struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logs) Write(p []byte) (int, error) { l.mu.Lock(); defer l.mu.Unlock(); return l.b.Write(p) }
func (l *logs) count(s string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(l.b.String(), s)
}

func start() (*Conductor, *logs) {
	l := &logs{}
	return New(slog.New(slog.NewTextHandler(l, nil))), l
}

// lines is some connections of one exchange.
type lines []*Connection

func open(m *Member, n int) (l lines) {
	for range n {
		l = append(l, m.Connection())
	}
	return l
}

func (l lines) report(rate, behind int) {
	for i, x := range l {
		d := time.Duration(0)
		if i < behind {
			d = time.Second
		}
		x.Report(float64(rate/len(l)), d)
	}
}

// TestOneAtATime: whoever asks, one action runs at a time, with pauses, the
// urgent first, the exchanges in turn. Only second copies do not wait.
func TestOneAtATime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := start()
		defer c.Close()
		a, b := c.Join("binance"), c.Join("kraken")
		var mu sync.Mutex
		var order []string
		running, last := 0, time.Time{}
		ask := func(m *Member, p Priority, what string) {
			m.Ask(p, func(done func()) {
				mu.Lock()
				defer mu.Unlock()
				if p == Restore {
					order = append(order, what)
					time.AfterFunc(time.Second, done)
					return
				}
				if running++; running > 1 {
					t.Error("two at a time")
				}
				if d := time.Since(last); d < pause {
					t.Errorf("%s only %v after the last", what, d)
				}
				order = append(order, what)
				time.AfterFunc(time.Second, func() {
					mu.Lock()
					running--
					last = time.Now()
					mu.Unlock()
					done()
				})
			})
		}
		ask(a, Settle, "a0") // begins at once
		synctest.Wait()
		ask(a, Settle, "a-settle")
		ask(a, Replace, "a-replace")
		ask(a, Relieve, "a1")
		ask(a, Relieve, "a2")
		ask(a, Relieve, "a3")
		ask(b, Relieve, "b1")
		ask(b, Restore, "b-restore")
		time.Sleep(time.Minute)
		mu.Lock()
		defer mu.Unlock()
		if got := strings.Join(order, " "); got != "a0 b-restore a1 b1 a2 a3 a-replace a-settle" {
			t.Errorf("order: %s", got)
		}
	})
}

// TestTogether: four second copies are opened at once when all is calm, one
// after another, next to one move; in a burst everything is one at a time.
func TestTogether(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := start()
		defer c.Close()
		a, b := c.Join("binance"), c.Join("kraken")
		l := open(a, 6)
		var mu sync.Mutex
		now, most := map[Priority]int{}, map[string]int{}
		var last time.Time
		ask := func(m *Member, p Priority) {
			m.Ask(p, func(done func()) {
				mu.Lock()
				defer mu.Unlock()
				if d := time.Since(last); d < pause {
					t.Errorf("%v only %v after the last has begun", p, d)
				}
				last = time.Now()
				now[p]++
				most[p.String()] = max(most[p.String()], now[p])
				most["all"] = max(most["all"], now[Restore]+now[Relieve])
				most["done"]++
				time.AfterFunc(4*time.Second, func() {
					mu.Lock()
					now[p]--
					mu.Unlock()
					done()
				})
			})
		}
		round := func(bytes, seconds int) map[string]int {
			mu.Lock()
			clear(most)
			mu.Unlock()
			for range 20 {
				ask(a, Restore)
				ask(b, Restore)
				ask(b, Relieve)
				synctest.Wait()
			}
			for range seconds {
				l.report(bytes, 0)
				time.Sleep(time.Second)
			}
			mu.Lock()
			defer mu.Unlock()
			return maps.Clone(most)
		}
		if got := round(1_000_000, 90); got["restore"] != 4 || got["relieve"] != 1 || got["all"] != 5 || got["done"] != 60 {
			t.Errorf("calm: %v", got)
		}
		for range 7 {
			l.report(8_000_000, 0)
			time.Sleep(time.Second)
		}
		if got := round(8_000_000, 40); c.State() != Burst || got["restore"] != 1 || got["relieve"] != 1 || got["all"] != 1 {
			t.Errorf("%v: %v", c.State(), got)
		}
	})
}

// TestUrgent: what saves data does not wait for anybody.
func TestUrgent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := start()
		defer c.Close()
		m := c.Join("binance")
		m.Ask(Settle, func(func()) {}) // never done
		synctest.Wait()
		n := 0
		for range 10 {
			m.Ask(Rescue, func(done func()) { n++; done() })
			m.Ask(Refill, func(done func()) { n++; done() })
		}
		if n != 20 {
			t.Errorf("%d of 20 have begun", n)
		}
	})
}

// TestTurns: many streams must move, and some have lost their second copy.
func TestTurns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := start()
		defer c.Close()
		m := c.Join("binance")
		got := ""
		for range 5 {
			m.Ask(Relieve, func(done func()) { got += "m"; done() })
		}
		for range 3 {
			m.Ask(Restore, func(done func()) { got += "c"; done() })
		}
		m.Ask(Replace, func(done func()) { got += "r"; done() })
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if got != "mcmcmcmmr" {
			t.Errorf("%s", got)
		}
	})
}

// TestLease: one who never says done holds up the others for a time, not for
// good, and a late done does not end what somebody else is doing.
func TestLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, l := start()
		defer c.Close()
		m := c.Join("binance")
		var late func()
		m.Ask(Relieve, func(done func()) { late = done })
		begun := map[string]time.Time{}
		at := time.Now()
		m.Ask(Relieve, func(done func()) { begun["second"] = time.Now(); time.AfterFunc(10*time.Second, done) })
		m.Ask(Relieve, func(done func()) { begun["third"] = time.Now(); done() })
		time.Sleep(lease + 2*time.Second)
		synctest.Wait()
		late()
		time.Sleep(time.Minute)
		synctest.Wait()
		if d := begun["second"].Sub(at); d < lease || d > lease+time.Second {
			t.Errorf("the second after %v", d)
		}
		if d := begun["third"].Sub(begun["second"]); d < 10*time.Second {
			t.Errorf("the third %v after the second", d)
		}
		if l.count("action overdue") != 1 {
			t.Errorf("log: %s", l.b.String())
		}
	})
}

func TestCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := start()
		m := c.Join("binance")
		m.Ask(Relieve, func(done func()) { time.AfterFunc(time.Second, done) })
		synctest.Wait()
		cancel := m.Ask(Relieve, func(func()) { t.Error("it was taken back") })
		cancel()
		ok := false
		m.Ask(Relieve, func(done func()) { ok = true; done() })
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if !ok {
			t.Error("what comes after is stuck")
		}
		cancel()
		m.Ask(Relieve, func(func()) {}) // not done
		m.Ask(Relieve, func(func()) { t.Error("after Close") })
		time.Sleep(time.Second)
		c.Close()
		time.Sleep(time.Hour)
	})
}

// TestBurst: in a burst only what relieves goes on, with longer pauses. It is
// over after a quiet minute.
func TestBurst(t *testing.T) {
	for _, burst := range []struct {
		name          string
		bytes, behind int
	}{{"traffic", 4_000_000, 0}, {"falling behind", 1_000_000, 5}} {
		synctest.Test(t, func(t *testing.T) {
			c, l := start()
			defer c.Close()
			a, b := c.Join("binance"), c.Join("coinbase")
			la, lb := open(a, 6), open(b, 6)
			seconds := func(n, bytes, behind int) {
				for range n {
					la.report(bytes/2, behind)
					lb.report(bytes/2, 0)
					time.Sleep(time.Second)
				}
				synctest.Wait()
			}
			seconds(120, 1_000_000, 0)
			if c.State() != Calm {
				t.Fatal("steady traffic is a burst")
			}
			seconds(1, burst.bytes, burst.behind)
			seconds(1, 1_000_000, 0)
			seconds(3, burst.bytes, 0)
			seconds(5, 1_000_000, 0)
			if c.State() != Calm {
				t.Errorf("%s: a single second is a burst", burst.name)
			}
			seconds(7, burst.bytes, burst.behind)
			if a.State() != Burst {
				t.Fatalf("%s: not a burst", burst.name)
			}
			var got []string
			for _, p := range []Priority{Settle, Replace, Restore, Relieve} {
				b.Ask(p, func(done func()) { got = append(got, p.String()); done() })
			}
			seconds(50, burst.bytes, burst.behind)
			during := []string{"relieve"}
			if burst.behind == 0 {
				during = []string{"relieve", "restore"}
			}
			if !slices.Equal(got, during) {
				t.Errorf("%s: during the burst: %q", burst.name, got)
			}
			seconds(50, 1_000_000, 0)
			if c.State() != Burst {
				t.Errorf("%s: over too soon", burst.name)
			}
			seconds(20, 1_000_000, 0)
			if c.State() != Calm || !slices.Equal(got, []string{"relieve", "restore", "replace", "settle"}) {
				t.Errorf("%s: after it: %v, %q", burst.name, c.State(), got)
			}
			if l.count("msg=load") != 2 {
				t.Errorf("%s: log: %s", burst.name, l.b.String())
			}
		})
	}
}

// TestSlowGrowth: traffic that grows over an hour is not a burst, and little
// traffic never is.
func TestSlowGrowth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := start()
		defer c.Close()
		l := open(c.Join("binance"), 10)
		rate := 100_000.0
		for range 3600 {
			l.report(int(rate), 1)
			rate *= 1.001
			time.Sleep(time.Second)
			if c.State() != Calm {
				t.Fatalf("a burst at %.0f bytes a second", rate)
			}
		}
	})
	synctest.Test(t, func(t *testing.T) {
		c, _ := start()
		defer c.Close()
		l := open(c.Join("binance"), 3)
		for i := range 600 {
			l.report(10_000+100_000*(i/300), 3)
			time.Sleep(time.Second)
		}
		if c.State() != Calm {
			t.Error("little traffic over three connections is a burst")
		}
		// Connections that are gone do not count.
		l = append(l, open(c.Join("kraken"), 5)...)
		l.report(100_000, 3)
		for _, x := range l[3:] {
			x.Close()
		}
		time.Sleep(5 * time.Second)
		if c.State() != Calm {
			t.Error("a burst of connections that are closed")
		}
	})
}

// TestOwnConnections: we open as many connections again, for the second copies.
// That is twice the traffic, but not a burst.
func TestOwnConnections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := start()
		defer c.Close()
		m := c.Join("binance")
		all := []lines{open(m, 5)}
		for i := range 600 {
			if i%60 == 59 {
				all = append(all, open(m, 5))
			}
			for _, l := range all {
				l.report(1_000_000, 0)
			}
			time.Sleep(time.Second)
			if c.State() != Calm {
				t.Fatalf("%v after %d s", c.State(), i)
			}
		}
	})
}

// TestNoBurst: traffic that grows a lot, and yet it means nothing.
func TestNoBurst(t *testing.T) {
	for name, traffic := range map[string]func(second int) int{
		"the streams of a new connection come one by one": func(i int) int { return min(1_000+i*i*2_000, 1_000_000) },
		"hardly any": func(i int) int { return map[bool]int{true: 1_000, false: 150_000}[i < 200] },
	} {
		synctest.Test(t, func(t *testing.T) {
			c, _ := start()
			defer c.Close()
			l := open(c.Join("binance"), 5)
			for i := range 400 {
				l.report(traffic(i), 0)
				time.Sleep(time.Second)
				if c.State() != Calm {
					t.Fatalf("%s: %v after %d s", name, c.State(), i)
				}
			}
		})
	}
}

// TestNewUsual: the traffic has grown for good. That is not a burst for ever.
func TestNewUsual(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := start()
		defer c.Close()
		l := open(c.Join("binance"), 5)
		took := 0
		for i := range 1200 {
			l.report(map[bool]int{true: 1_000_000, false: 4_000_000}[i < 400], 0)
			time.Sleep(time.Second)
			if c.State() == Burst {
				took++
			}
		}
		if c.State() != Calm || took < 90 || took > 400 {
			t.Errorf("%v in the end, %d s of burst", c.State(), took)
		}
	})
}

// TestTight: the machine is short of something. That outweighs a burst.
func TestTight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := &logs{}
		var mu sync.Mutex
		var s shortage
		c := begin(slog.New(slog.NewTextHandler(l, nil)), func() shortage { mu.Lock(); defer mu.Unlock(); return s })
		defer c.Close()
		m := c.Join("binance")
		x := open(m, 6)
		set := func(x shortage) { mu.Lock(); s = x; mu.Unlock() }
		for range 3 {
			x.report(1000, 6)
			time.Sleep(time.Second)
		}
		if c.State() != Burst {
			t.Fatal("no burst")
		}
		set(shortage{memory: true})
		time.Sleep(time.Second)
		for range 3 {
			x.report(1000, 6)
			time.Sleep(time.Second)
		}
		if m.State() != Tight {
			t.Error("not tight")
		}
		set(shortage{})
		x.report(1000, 0)
		time.Sleep(quietFor + 2*time.Second)
		if c.State() != Calm {
			t.Error("tight for good")
		}
		if l.count("to=tight processor=false memory=true") != 1 || l.count("to=calm") != 1 {
			t.Errorf("log: %s", l.b.String())
		}
	})
}

// TestTightRestore: when only the processor runs short, second copies are opened
// one after another, since a stream with one copy is at risk. When memory does,
// they are not.
func TestTightRestore(t *testing.T) {
	for _, memory := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			var mu sync.Mutex
			s := shortage{processor: true, memory: memory}
			c := begin(slog.New(slog.DiscardHandler), func() shortage { mu.Lock(); defer mu.Unlock(); return s })
			defer c.Close()
			m := c.Join("binance")
			x := open(m, 6)
			x.report(1000, 0)
			time.Sleep(3 * time.Second)
			if c.State() != Tight {
				t.Fatal("not tight")
			}
			var at []time.Time
			for range 3 {
				m.Ask(Restore, func(done func()) {
					mu.Lock()
					defer mu.Unlock()
					at = append(at, time.Now())
					time.AfterFunc(2*time.Second, done)
				})
			}
			m.Ask(Settle, func(func()) { t.Error("a stream is moved for order") })
			time.Sleep(20 * time.Second)
			if memory {
				mu.Lock()
				if len(at) == 0 {
					s.memory = false // the processor is short still
				}
				mu.Unlock()
				time.Sleep(quietFor + 20*time.Second)
			}
			mu.Lock()
			defer mu.Unlock()
			switch {
			case s.memory:
				t.Errorf("%d copies opened without memory for them", len(at))
			case len(at) != 3 || at[1].Sub(at[0]) < 2*time.Second || at[2].Sub(at[1]) < 2*time.Second:
				t.Errorf("copies opened at %v", at)
			}
		})
	}
}

func TestMachine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		probe := machine()
		for i, late := range []time.Duration{0, 0, 200, 0, 0, 40, 10, 0, 0, 80} {
			time.Sleep(tick + late*time.Millisecond)
			if s := probe(); s.processor {
				t.Errorf("tick %d: short after single delays", i)
			}
		}
		n := 0
		for range 10 {
			time.Sleep(tick + 70*time.Millisecond)
			if probe().processor {
				n++
			}
		}
		if n < 7 {
			t.Errorf("late every time, and short only %d times of 10", n)
		}
		for range lateOf {
			time.Sleep(tick)
			probe()
		}
		if s := probe(); s.processor || s.memory {
			t.Errorf("still short: %+v", s)
		}
	})
	old := debug.SetMemoryLimit(1 << 20)
	defer debug.SetMemoryLimit(old)
	if !machine()().memory {
		t.Error("a megabyte is enough")
	}
	debug.SetMemoryLimit(math.MaxInt64 - 1)
	if machine()().memory {
		t.Error("nothing is enough")
	}
}

// TestChaos is for the race detector and for whoever gets stuck.
func TestChaos(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := start()
		var asked, begun, gone sync.WaitGroup
		var mu sync.Mutex
		n := 0
		for i := range uint64(4) {
			m := c.Join("m")
			asked.Go(func() {
				r := rand.New(rand.NewPCG(i, 1))
				l := open(m, 5)
				for range 100 {
					begun.Add(1)
					hold := r.N(3 * time.Second)
					cancel := m.Ask(Priority(r.IntN(int(priorities))), func(done func()) {
						mu.Lock()
						n++
						mu.Unlock()
						begun.Done()
						time.AfterFunc(hold, done)
					})
					if r.IntN(10) == 0 {
						gone.Go(func() { time.Sleep(3 * time.Hour); cancel() })
					}
					l.report(r.IntN(1_000_000), r.IntN(3))
					time.Sleep(r.N(2 * time.Second))
				}
			})
		}
		asked.Wait()
		begun.Wait()
		gone.Wait()
		if n != 400 {
			t.Errorf("%d of 400 have begun", n)
		}
		c.Close()
	})
}
