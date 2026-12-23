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
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/pequin/exmd/internal/stamp"
)

// Kind is what a window counts.
type Kind string

const (
	Weight      Kind = "weight"      // REQUEST_WEIGHT
	Raw         Kind = "raw"         // RAW_REQUESTS: requests, whatever they weigh
	Connections Kind = "connections" // attempts to connect
)

// Window is one limit: at most Limit of Kind in every interval of Every.
//
// A window of the exchange starts anew at round moments of its own clock: a
// minute at 00 seconds. If nothing is known of these moments, the window is
// Sliding: any interval of Every obeys the limit, wherever it starts.
type Window struct {
	Kind    Kind
	Every   time.Duration
	Limit   int
	Sliding bool
}

// String is for the log: "6000 weight in 1m0s".
func (w Window) String() string {
	return fmt.Sprintf("%d %s in %v", w.Limit, w.Kind, w.Every)
}

// Cost is what one request or connection takes from a pool.
type Cost struct {
	Weight, Raw, Connections int
}

func (c Cost) of(k Kind) int {
	switch k {
	case Weight:
		return c.Weight
	case Raw:
		return c.Raw
	default:
		return c.Connections
	}
}

// window is a Window and what is used of it.
//
// Of a calendar window, used is never less than what the exchange has counted,
// in whatever order the replies come. It consists of
//
//   - the highest count that the exchange has told for this interval: it has
//     everything that had been counted when that reply was made, and so every
//     request whose reply told a count;
//   - the requests on their way: they may be in that count already, and then
//     used is too high until their replies come;
//   - the requests that have ended and may be missing in that count.
type window struct {
	Window
	used int
	away int // the part of used that belongs to requests on their way

	// Of a calendar window.
	index   int64         // the interval that used is about, since the epoch; unknown before the first time from the exchange
	told    map[int64]int // the highest count of the exchange, by interval: this one and those next to it
	missing []missing

	// Of a sliding window: what used consists of, besides away.
	spent []spent
}

type spent struct {
	at time.Time
	n  int
}

// missing is the cost of requests that have ended, but may not be in the
// highest count.
type missing struct {
	n           int
	first, last int64     // the intervals that the exchange may have counted them in
	until       time.Time // it has counted them by then
}

const (
	unknown = -1
	forever = math.MaxInt64
)

// lateness is how long after we stop waiting for a reply the request may still
// reach the exchange.
const lateness = 10 * time.Second

func newWindow(w Window) *window {
	return &window{Window: w, index: unknown, told: map[int64]int{}}
}

func (w *window) indexOf(t stamp.Time) int64 {
	return int64(t) / int64(w.Every)
}

// roll starts the interval index, unless it or a later one has started.
func (w *window) roll(index int64) {
	if index <= w.index {
		return
	}
	if w.index == unknown {
		// What has ended before the first time from the exchange belongs here,
		// or to the next interval if it is late.
		for i := range w.missing {
			w.missing[i].last = min(w.missing[i].last, index+1)
		}
	}
	w.turn(index)
}

// turn goes to a later interval.
func (w *window) turn(index int64) {
	w.index = index
	maps.DeleteFunc(w.told, func(i int64, _ int) bool { return i < index-1 || i > index+1 })
	w.missing = slices.DeleteFunc(w.missing, func(m missing) bool { return m.last < index })
	w.count()
}

// doubt goes to an interval, earlier or later, that does not follow from the
// time so far: the clock was wrong before or is now. So nobody knows which
// interval the counts were about, and all that is used stays used until a
// request that leaves later tells better.
func (w *window) doubt(index int64, now time.Time) {
	used := w.used - w.away
	clear(w.told)
	w.missing = slices.DeleteFunc(w.missing, func(m missing) bool { return m.last <= index })
	for i := range w.missing {
		w.missing[i].first = max(w.missing[i].first, index+1)
	}
	w.index = index
	w.miss(missing{used, index, index, now})
	w.count()
}

// count adds up what is used of a calendar window.
func (w *window) count() {
	w.used = w.away + w.ended(w.index)
}

// ended is what the requests that have ended, ours and those of others, may
// have used of an interval.
func (w *window) ended(index int64) int {
	n := w.told[index]
	for _, m := range w.missing {
		if index == unknown || m.first <= index && index <= m.last {
			n += m.n
		}
	}
	return n
}

// miss adds requests that have ended.
func (w *window) miss(m missing) {
	if m.n <= 0 || m.last < m.first || m.last < w.index {
		return
	}
	if k := len(w.missing) - 1; k >= 0 && w.missing[k].first == m.first && w.missing[k].last == m.last {
		// A window without counts from the exchange would hold thousands.
		w.missing[k].n += m.n
		w.missing[k].until = later(w.missing[k].until, m.until)
		return
	}
	w.missing = append(w.missing, m)
}

// tell takes a count of the exchange for an interval, from the reply to a
// request that left at sent.
func (w *window) tell(index int64, count int, sent time.Time) {
	w.told[index] = max(w.told[index], count)
	// The exchange counts one after another: what it had counted before this
	// request left is in this count, or belongs to an earlier interval.
	w.missing = slices.DeleteFunc(w.missing, func(m missing) bool { return !m.until.After(sent) })
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// slide drops what a sliding window no longer covers and counts the rest.
func (w *window) slide(now time.Time) {
	w.used = w.away
	w.spent = slices.DeleteFunc(w.spent, func(s spent) bool {
		if now.Sub(s.at) >= w.Every {
			return true
		}
		w.used += s.n
		return false
	})
}

// frees returns how long after now a sliding window has room for n more.
func (w *window) frees(now time.Time, n, limit int) time.Duration {
	used := w.used
	for _, s := range w.spent {
		if used+n <= limit {
			break
		}
		used -= s.n
		if used+n <= limit {
			return s.at.Add(w.Every).Sub(now)
		}
	}
	if used+n > limit { // the room is taken by requests on their way
		return w.Every
	}
	return 0
}

// room is the part of the limit that may be used if the share reserve of it is
// left to other processes of the same IP.
func (w *window) room(reserve float64) int {
	return int(math.Floor(float64(w.Limit) * (1 - reserve)))
}
