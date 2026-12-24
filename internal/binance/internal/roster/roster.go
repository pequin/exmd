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

// Package roster keeps the streams of a market in step with two things that
// change by themselves: which symbols the exchange has, and which of them the
// user wants. A symbol that is listed anew comes in without anybody asking, if
// the user wants such ones.
package roster

import (
	"math/bits"
	"sync"
	"time"
)

// Config is what a Roster is made of. Its functions are called one at a time. S is
// a symbol, and W what the user wants of one.
type Config[S, W any] struct {
	Name func(s *S) string
	Data func(w W) uint32 // which kinds of data W asks for, a bit for each; 0: none

	// List takes all symbols whenever something about them has changed, before the
	// user is asked what he wants.
	List func(all []S)

	// Set switches kinds of data on and off for a symbol. w is what the user wants
	// now; it is empty if the symbol has gone.
	Set func(s *S, w W, on, off uint32)

	// Gone and Back tell that the exchange does not have a wanted symbol any more,
	// and that it has it again within Linger. Forget tells that Linger is over, after
	// Set. nil: nobody needs that.
	Gone, Back, Forget func(s *S)

	// Done takes the symbols that are wanted and still there, after a change. nil:
	// nobody needs that.
	Done func(wanted []S)

	// Linger is how long a symbol stays after the exchange has taken it from its
	// list: the last trades are still on their way, and so is the end of its order
	// book.
	Linger time.Duration

	// Ready is when the first symbols may be switched on; nil: at once.
	Ready <-chan struct{}
}

// Roster is what is wanted of a market. It is safe for concurrent use.
type Roster[S, W any] struct {
	cfg  Config[S, W]
	news chan struct{}
	stop chan struct{}
	done sync.WaitGroup

	mu   sync.Mutex
	list []S // the newest
	came bool
	want func(s *S) W

	on map[string]*entry[S] // of the goroutine
}

// entry is a symbol of which something is switched on.
type entry[S any] struct {
	symbol S
	data   uint32
	gone   time.Time // when it was missed in the list; zero: it is there
}

// Open starts without symbols.
func Open[S, W any](cfg Config[S, W]) *Roster[S, W] {
	r := &Roster[S, W]{cfg: cfg, news: make(chan struct{}, 1), stop: make(chan struct{}), on: map[string]*entry[S]{}}
	r.done.Go(r.run)
	return r
}

// Close ends it. What is switched on stays so.
func (r *Roster[S, W]) Close() {
	close(r.stop)
	r.done.Wait()
}

// Update takes all symbols that the exchange has. Do not change the list any more.
func (r *Roster[S, W]) Update(list []S) {
	r.mu.Lock()
	r.list, r.came = list, true
	r.mu.Unlock()
	r.wake()
}

// Follow sets what the user wants; it takes the place of the last one.
func (r *Roster[S, W]) Follow(want func(s *S) W) {
	r.mu.Lock()
	r.want = want
	r.mu.Unlock()
	r.wake()
}

func (r *Roster[S, W]) wake() {
	select {
	case r.news <- struct{}{}:
	default:
	}
}

func (r *Roster[S, W]) run() {
	ready := r.cfg.Ready
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-r.stop:
			return
		case <-ready:
			ready = nil
		case <-r.news:
		case <-timer.C:
		}
		r.mu.Lock()
		list, came, want := r.list, r.came, r.want
		r.came = false
		r.mu.Unlock()
		if came {
			r.cfg.List(list)
		}
		if ready == nil && list != nil && want != nil {
			if next := r.apply(list, want); !next.IsZero() {
				timer.Reset(time.Until(next))
			}
		}
	}
}

// apply switches on and off what is needed for that. It returns when to come
// again because of a symbol that has gone.
func (r *Roster[S, W]) apply(list []S, want func(s *S) W) (next time.Time) {
	there := make(map[string]bool, len(list))
	var wanted []S
	for i := range list {
		s := list[i] // the user may change what he gets
		name := r.cfg.Name(&s)
		there[name] = true
		w := want(&s)
		data := r.cfg.Data(w)
		e := r.on[name]
		switch {
		case e == nil && data == 0:
			continue
		case e == nil:
			e = &entry[S]{}
			r.on[name] = e
		}
		back := !e.gone.IsZero()
		e.symbol, e.gone = list[i], time.Time{}
		if back && data != 0 {
			call(r.cfg.Back, &e.symbol)
		}
		if on, off := data&^e.data, e.data&^data; on|off != 0 {
			e.data = data
			r.cfg.Set(&e.symbol, w, on, off)
		}
		if data == 0 {
			delete(r.on, name)
			continue
		}
		wanted = append(wanted, list[i])
	}
	now := time.Now()
	for name, e := range r.on {
		if there[name] {
			continue
		}
		if e.gone.IsZero() {
			e.gone = now
			call(r.cfg.Gone, &e.symbol)
		}
		if at := e.gone.Add(r.cfg.Linger); at.After(now) {
			if next.IsZero() || at.Before(next) {
				next = at
			}
			continue
		}
		delete(r.on, name)
		var nothing W
		r.cfg.Set(&e.symbol, nothing, 0, e.data)
		call(r.cfg.Forget, &e.symbol)
	}
	if r.cfg.Done != nil {
		r.cfg.Done(wanted)
	}
	return next
}

func call[S any](f func(*S), s *S) {
	if f != nil {
		f(s)
	}
}

// Bits calls f for every bit that is set.
func Bits(data uint32, f func(bit uint32)) {
	for ; data != 0; data &= data - 1 {
		f(1 << bits.TrailingZeros32(data))
	}
}
