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
type window struct {
	Window
	used int
	away int // the part of used that belongs to requests on their way

	// Of a calendar window.
	index    int64 // which interval since the epoch used belongs to; unknown before the first time from the exchange
	next     int   // requests of this interval that the exchange may have counted in the next one
	reported int   // the last count from the exchange, valid if known
	known    bool
	late     []spent // requests without a reply that the exchange may count yet

	// Of a sliding window: what used consists of, besides away.
	spent []spent
}

type spent struct {
	at time.Time
	n  int
}

const unknown = -1

// lateness is how long after we stop waiting for a reply the request may still
// reach the exchange.
const lateness = 10 * time.Second

func newWindow(w Window) *window {
	return &window{Window: w, index: unknown}
}

func (w *window) indexOf(t stamp.Time) int64 {
	return int64(t) / int64(w.Every)
}

// roll starts the interval index, unless it or a later one has started.
func (w *window) roll(index int64) {
	switch {
	case index <= w.index:
		return
	case w.index == unknown: // keep used: it may belong here
	case index == w.index+1:
		w.used = w.next
	default:
		w.used = 0
	}
	w.index, w.next, w.known = index, 0, false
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

// overdue is the cost of the requests that the exchange may count yet, though
// it has not told of them.
func (w *window) overdue(now time.Time) (n int) {
	w.late = slices.DeleteFunc(w.late, func(s spent) bool { return now.Sub(s.at) >= lateness })
	for _, s := range w.late {
		n += s.n
	}
	return n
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
