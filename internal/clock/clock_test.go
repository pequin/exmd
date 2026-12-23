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

package clock

import (
	"math/rand/v2"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/exmd/internal/stamp"
)

// exchange is a clock that is ahead of the local one by offset and runs faster
// by rate.
type exchange struct {
	start  time.Time
	offset time.Duration
	rate   float64
}

func (x *exchange) now() stamp.Time {
	d := time.Since(x.start)
	return stamp.Time(x.start.Add(x.offset).UnixNano() + int64(d) + int64(float64(d)*x.rate))
}

// ask makes a request with the given delays there and back.
func (x *exchange) ask(c *Clock, there, back, unit time.Duration) {
	sent := time.Now()
	time.Sleep(there)
	server := x.now() / stamp.Time(unit) * stamp.Time(unit)
	time.Sleep(back)
	c.Observe(sent, time.Now(), server, unit)
}

func check(t *testing.T, c *Clock, x *exchange) (width time.Duration) {
	t.Helper()
	earliest, latest, ok := c.Now()
	now := x.now()
	if !ok || now < earliest || now > latest {
		t.Fatalf("the exchange has %d, outside [%d, %d], %v", now, earliest, latest, ok)
	}
	return time.Duration(latest - earliest)
}

func TestUnknown(t *testing.T) {
	c := New()
	c.Observe(time.Now(), time.Now(), 0, time.Millisecond) // no time in the reply
	if _, _, ok := c.Now(); ok {
		t.Error("Now knows the time")
	}
	if _, ok := c.Until(1); ok {
		t.Error("Until knows the time")
	}
}

// TestBounds: the time of the exchange is always within the bounds, for any
// offset, drift, delays and precision, and however long nobody asks.
func TestBounds(t *testing.T) {
	for seed := range uint64(200) {
		synctest.Test(t, func(t *testing.T) {
			r := rand.New(rand.NewPCG(seed, 1))
			x := &exchange{
				start:  time.Now(),
				offset: r.N(48*time.Hour) - 24*time.Hour,
				rate:   (r.Float64()*2 - 1) * 400e-6,
			}
			c := New()
			for range 100 {
				unit := time.Millisecond
				if r.IntN(3) == 0 {
					unit = time.Second
				}
				x.ask(c, r.N(400*time.Millisecond), r.N(400*time.Millisecond), unit)
				check(t, c, x)
				time.Sleep(r.N(5 * time.Minute))
				check(t, c, x)
			}
		})
	}
}

// TestNarrowing: replies with uneven delays give tighter bounds together than
// any of them alone.
func TestNarrowing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x, c := &exchange{start: time.Now(), offset: -3 * time.Hour}, New()
		x.ask(c, 10*time.Millisecond, 200*time.Millisecond, time.Millisecond)
		x.ask(c, 200*time.Millisecond, 10*time.Millisecond, time.Millisecond)
		if width := check(t, c, x); width > 25*time.Millisecond {
			t.Errorf("the bounds are %v apart", width)
		}
	})
}

// TestContradiction: Observe tells when a reply does not agree with those
// before it, and believes the last one.
func TestContradiction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x, c := &exchange{start: time.Now(), offset: time.Hour}, New()
		for i, c1 := range []struct {
			jump time.Duration
			want bool
		}{{0, false}, {0, false}, {time.Minute, true}, {0, false}, {-time.Hour, true}, {0, false}, {5 * time.Millisecond, false}} {
			x.offset += c1.jump
			sent := time.Now()
			time.Sleep(10 * time.Millisecond)
			server := x.now()
			time.Sleep(10 * time.Millisecond)
			if got := c.Observe(sent, time.Now(), server, time.Millisecond); got != c1.want {
				t.Errorf("reply %d: contradicts %v", i, got)
			}
			check(t, c, x)
		}
	})
}

func TestUntil(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x, c := &exchange{start: time.Now(), offset: time.Hour, rate: -400e-6}, New()
		x.ask(c, 100*time.Millisecond, 100*time.Millisecond, time.Millisecond)

		minute := stamp.Time(time.Minute)
		next := (x.now()/minute + 1) * minute
		wait, ok := c.Until(next)
		if !ok || wait <= 0 {
			t.Fatalf("Until = %v, %v", wait, ok)
		}
		time.Sleep(wait)
		if x.now() < next {
			t.Errorf("the minute has not come on the exchange, %v left", time.Duration(next-x.now()))
		}
		if late := time.Duration(x.now() - next); late > 300*time.Millisecond {
			t.Errorf("%v late", late)
		}
		if again, _ := c.Until(next); again != 0 {
			t.Errorf("after the wait Until is %v", again)
		}
	})
}

// TestJump: the exchange moves its clock, or the machine sleeps and its
// monotonic clock stands still. One reply is enough to recover.
func TestJump(t *testing.T) {
	for _, jump := range []time.Duration{-time.Hour, -2 * time.Second, 2 * time.Second, 8 * time.Hour} {
		synctest.Test(t, func(t *testing.T) {
			x, c := &exchange{start: time.Now()}, New()
			x.ask(c, 50*time.Millisecond, 50*time.Millisecond, time.Millisecond)
			x.offset += jump
			x.ask(c, 50*time.Millisecond, 50*time.Millisecond, time.Millisecond)
			check(t, c, x)
		})
	}
}

// TestOrder: replies may be reported out of order.
func TestOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		x, c := &exchange{start: time.Now(), offset: time.Minute, rate: 400e-6}, New()
		type reply struct {
			sent, received time.Time
			server         stamp.Time
		}
		var replies []reply
		for range 20 {
			sent := time.Now()
			time.Sleep(30 * time.Millisecond)
			server := x.now()
			time.Sleep(70 * time.Millisecond)
			replies = append(replies, reply{sent, time.Now(), server})
			time.Sleep(10 * time.Second)
		}
		for i := range replies {
			r := replies[(i*7)%len(replies)]
			c.Observe(r.sent, r.received, r.server, 1)
			check(t, c, x)
		}
	})
}
