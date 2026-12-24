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

package poll

import (
	"context"
	"reflect"
	"time"

	"github.com/pequin/exmd/internal/binance/internal/pool"
	"github.com/pequin/exmd/internal/stamp"
)

// Clock is the time of the exchange. The clock of the machine may be wrong.
type Clock struct {
	Set  *pool.Set
	Call pool.Call // one that draws from the pool whose replies tell the time
}

// Now returns a moment that has certainly come on the exchange; ok is false
// until its first reply.
func (c Clock) Now() (now stamp.Time, ok bool) { return c.Set.Now(c.Call) }

// Turns is the times of one row, by the clock of the exchange. It is for the
// functions of the row, so it has no lock.
type Turns struct {
	Clock Clock
	next  stamp.Time
	asked stamp.Time
}

// At is for Plan.At: when it is certainly this late on the exchange; never if it
// is 0 or nobody knows how late it is.
func (t *Turns) At(at stamp.Time) time.Time {
	now, ok := t.Clock.Now()
	if !ok || at == 0 {
		return time.Time{}
	}
	t.next = at
	return time.Now().Add(time.Duration(at - now))
}

// Begin returns the time for Done. Take it before the request goes out: what
// happens later is not in the reply.
func (t *Turns) Begin() stamp.Time {
	now, _ := t.Clock.Now()
	// The bounds of the time move a bit, and a turn is not to come twice.
	return max(now, t.next)
}

// Done tells that a request which began then has worked. If it has not, the turn
// stays, and the queue makes the row wait.
func (t *Turns) Done(begin stamp.Time) { t.asked = begin }

// Asked returns when the last request that worked began, 0 if there was none.
func (t *Turns) Asked() stamp.Time { return t.asked }

// After returns the first turn after the last request, if there is to be one so
// long after begin as each of the steps; 0 if there is none left. A begin of 0
// is one that has not been.
func (t *Turns) After(begin stamp.Time, steps ...time.Duration) stamp.Time {
	if begin == 0 {
		return 0
	}
	for _, s := range steps {
		if at := begin + stamp.Time(s); at > t.asked {
			return at
		}
	}
	return 0
}

// Round returns the last moment up to t that is a whole multiple of every: the
// beginning of its hour or of its day.
func Round(t stamp.Time, every time.Duration) stamp.Time { return t - t%stamp.Time(every) }

// First returns the earliest of the times that are not 0.
func First(times ...stamp.Time) (first stamp.Time) {
	for _, t := range times {
		if t != 0 && (first == 0 || t < first) {
			first = t
		}
	}
	return first
}

// List is a row for a request that brings a whole list. It gives the list out
// only if it differs from the last one.
type List[T any] struct {
	Turns
	Ask  func(ctx context.Context) (T, error)
	Next func(last T) stamp.Time // when to ask again, after the first time
	Same func(a, b T) bool       // nil: if they are equal in every respect
	Give func(T)                 // may be nil

	last  T
	known bool
}

// Plan is a plan. The row is urgent, and the first time is now.
func (l *List[T]) Plan() Plan {
	if l.asked == 0 {
		return Plan{At: time.Now(), Urgent: true}
	}
	return Plan{At: l.At(l.Next(l.last)), Urgent: true}
}

// Request is an Ask.
func (l *List[T]) Request(ctx context.Context) (func(), error) {
	begin := l.Begin()
	v, err := l.Ask(ctx)
	if err != nil {
		return nil, err
	}
	if begin == 0 { // this was the reply that has told the time
		begin = l.Begin()
	}
	l.Done(begin)
	same := l.Same
	if same == nil {
		same = func(a, b T) bool { return reflect.DeepEqual(a, b) }
	}
	if l.known && same(l.last, v) {
		return nil, nil
	}
	l.last, l.known = v, true
	if l.Give == nil {
		return nil, nil
	}
	return func() { l.Give(v) }, nil
}
