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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// spareTime makes calls that can wait, as many at a time as there are workers,
// and returns when each went out.
func spareTime(t *testing.T, s *Set, m *model, call Call, real Cost, workers int, even bool, last time.Duration) (at []time.Time) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), last)
	defer cancel()
	type sent struct{ at time.Time }
	all := make(chan sent, 10_000)
	for range workers {
		go func() {
			for s.Spare(ctx, call, 0.85, even) == nil {
				all <- sent{time.Now()}
				if _, err := do(t.Context(), s, m, call, real, 2*time.Millisecond, 3*time.Millisecond); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	<-ctx.Done()
	synctest.Wait()
	time.Sleep(time.Second)
	for len(all) > 0 {
		at = append(at, (<-all).at)
	}
	slices.SortFunc(at, time.Time.Compare)
	return at
}

// most is how many there are in any interval of this length.
func most(at []time.Time, in time.Duration) (n int) {
	for i, from := range at {
		k := i
		for k < len(at) && at[k].Sub(from) < in {
			k++
		}
		n = max(n, k-i)
	}
	return n
}

// TestSpareEven: a fast connection does not use up the minute in its first
// second, and all of the share is used.
func TestSpareEven(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, m := openSeveral(t), newModel(0, 0, weight1m)
		begin(t, s, m)
		know(t, s, m, map[Call]int{depth(100): 5})
		toTurn(m, 0)
		at := spareTime(t, s, m, depth(100), Cost{Weight: 5, Raw: 1}, 10, true, 5*time.Minute)
		// 85 % of 600 is 102 calls a minute.
		if n := len(at); n < 5*102-10 || n > 5*102+5 {
			t.Errorf("%d calls in 5 minutes, want 510", n)
		}
		if n := most(at, 10*time.Second); n > 19 {
			t.Errorf("%d calls in 10 seconds, want 17", n)
		}
		if n := most(at, 100*time.Millisecond); n > 2 {
			t.Errorf("%d calls at once", n)
		}
		if m.violations > 0 || m.peak > 515 {
			t.Errorf("%d violations, %d used in a minute", m.violations, m.peak)
		}
	})
}

// TestSpareShare: not even, up to the share, and the rest is there for others.
func TestSpareShare(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, m := openSeveral(t), newModel(0, 0, weight1m)
		begin(t, s, m)
		know(t, s, m, map[Call]int{depth(100): 5})
		toTurn(m, 0)
		at := spareTime(t, s, m, depth(100), Cost{Weight: 5, Raw: 1}, 1, false, 50*time.Second)
		if n := len(at); n != 102 || at[n-1].Sub(at[0]) > 2*time.Second {
			t.Errorf("%d calls, the last after %v; want 102 at once", n, at[n-1].Sub(at[0]))
		}
		begun := time.Now()
		for range 18 {
			if _, err := do(t.Context(), s, m, depth(100), Cost{Weight: 5, Raw: 1}, time.Millisecond, time.Millisecond); err != nil {
				t.Fatal(err)
			}
		}
		if d := time.Since(begun); d > time.Second {
			t.Errorf("the reserve took %v", d)
		}
	})
}

// TestSpareSliding: the share holds for any 5 minutes.
func TestSpareSliding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, m := openSet(t, nil), newModel(0, 0)
		at := spareTime(t, s, m, Call{"rest", "funding", 0}, Cost{}, 1, true, 21*time.Minute)
		if n, all := most(at, 5*time.Minute), len(at); n != 42 || all < 5*42-3 {
			t.Errorf("%d calls, at most %d in 5 minutes; want 210 and 42", all, n)
		}
	})
}

// TestSpareYields: as long as others wait for the limit, a call that can wait
// does not go.
func TestSpareYields(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, m := openSet(t, nil), newModel(0, 0, weight1m)
		begin(t, s, m)
		toTurn(m, 0)
		time.Sleep(time.Millisecond)
		begun, done := time.Now(), atomic.Int32{}
		var others sync.WaitGroup
		defer others.Wait()
		for range 3 { // so that there is always one who waits
			others.Go(func() {
				for range 10 { // in all 750 of 600
					if _, err := do(t.Context(), s, m, depth(500), Cost{Weight: 25, Raw: 1}, 50*time.Millisecond, 50*time.Millisecond); err != nil {
						t.Error(err)
					}
					done.Add(1)
				}
			})
		}
		synctest.Wait()
		if err := s.Spare(t.Context(), depth(100), 0.85, false); err != nil {
			t.Fatal(err)
		}
		// 23 of the others fit, and the 24th waits for the next minute.
		if d := time.Since(begun); d < time.Minute || d > 61*time.Second || done.Load() < 23 {
			t.Errorf("after %v and %d of the others", d, done.Load())
		}
	})
}

// TestSpareWaits: while the pool is closed, and while the exchange has told us
// to wait.
func TestSpareWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, m := openSet(t, nil), newModel(0, 0, weight1m)
		took := func() time.Duration {
			t.Helper()
			begun := time.Now()
			if err := s.Spare(t.Context(), depth(100), 0.85, false); err != nil {
				t.Fatal(err)
			}
			return time.Since(begun)
		}
		go func() {
			time.Sleep(8 * time.Second)
			if _, err := do(t.Context(), s, m, timeCall, Cost{Weight: 1, Raw: 1}, 0, 0); err != nil {
				t.Error(err)
			}
			time.Sleep(2*time.Second + 300*time.Millisecond)
			if err := s.SetLimits("rest", withRaw([]Window{weight1m})); err != nil {
				t.Error(err)
			}
		}()
		if d := took(); d != 10*time.Second+300*time.Millisecond { // at once, not at the next second
			t.Errorf("the pool has opened after 10.3s, Spare after %v", d)
		}
		for _, c := range []struct {
			status int
			want   time.Duration
		}{{429, 30 * time.Second}, {418, 31 * time.Second}} {
			ticket, err := s.Acquire(t.Context(), depth(100))
			if err != nil {
				t.Fatal(err)
			}
			ticket.Done(Reply{Status: c.status, RetryAfter: 30 * time.Second})
			if d := took(); d != c.want {
				t.Errorf("status %d: after %v, want %v", c.status, d, c.want)
			}
		}
	})
}

func TestSpareErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := openSet(t, nil)
		if err := s.Spare(canceled(t), depth(100), 0.85, false); !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
		if err := s.Spare(canceled(t), Call{"rest", "funding", 0}, 0.85, false); !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer cancel()
		begun := time.Now()
		if err := s.Spare(ctx, depth(100), 0.85, false); !errors.Is(err, context.DeadlineExceeded) || time.Since(begun) != 1500*time.Millisecond {
			t.Error(err, time.Since(begun))
		}
		if err := s.Spare(t.Context(), Call{"rest", "nope", 0}, 0.85, false); err == nil || !strings.Contains(err.Error(), "not known") {
			t.Error(err)
		}
	})
}

// TestNow: by the replies, whatever the clock of the machine says.
func TestNow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, m := openSet(t, nil), newModel(-3*time.Hour, 0, weight1m)
		if now, ok := s.Now(timeCall); ok {
			t.Error("before the first reply it is", now)
		}
		begin(t, s, m)
		time.Sleep(time.Minute)
		now, ok := s.Now(depth(100)) // the same pool
		if late := time.Duration(m.now() - now); !ok || late < 0 || late > 200*time.Millisecond {
			t.Errorf("%v late, %v", late, ok)
		}
		if _, ok := s.Now(Call{"rest", "funding", 0}); ok {
			t.Error("another pool knows it")
		}
		if _, ok := s.Now(Call{"rest", "nope", 0}); ok {
			t.Error("a call that is not known")
		}
	})
}
