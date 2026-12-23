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

// Package clock keeps the time of an exchange without trusting the local date.
//
// The local date of a server may be wrong, may jump, and never agrees with an
// exchange. A Clock therefore uses only the monotonic clock of the process,
// and learns the time of the exchange from its replies. The answer is a pair
// of bounds, not a guess: a request left at one moment and its reply came at
// another, and the exchange read its clock somewhere in between.
package clock

import (
	"sync"
	"time"

	"github.com/pequin/exmd/internal/stamp"
)

// drift is how fast two clocks may diverge: 500 parts per million, the most by
// which an operating system slews its clock and far more than a crystal errs.
const drift = 500e-6

// Clock is the clock of one source of time: a host, or a counter of an
// exchange. Different sources must not share a Clock, even if they belong to
// one exchange. It is safe for concurrent use. Create it with New.
type Clock struct {
	origin time.Time // carries the monotonic reading that all moments are counted from

	mu       sync.Mutex
	observed bool
	at       time.Duration // when low and high were true, since origin
	low      time.Duration // the exchange is ahead of the time since origin by at least low
	high     time.Duration // and by at most high
}

// New returns a clock that knows nothing yet.
func New() *Clock {
	return &Clock{origin: time.Now()}
}

// Observe learns from a reply: the request left at sent, the reply came at
// received, and it says that the time of the exchange was server. unit is the
// precision of server: a millisecond for serverTime, a second for the Date
// header. sent and received must come from time.Now.
//
// A reply without a time (server is 0) is ignored. A reply that contradicts
// the bounds, because the machine slept or the exchange moved its clock,
// replaces them. Observe reports whether it did: either this reply is wrong or
// what was believed before.
func (c *Clock) Observe(sent, received time.Time, server stamp.Time, unit time.Duration) (contradicts bool) {
	if server.IsZero() || received.Before(sent) {
		return false
	}
	at := received.Sub(c.origin)
	low := time.Duration(server) - at
	high := time.Duration(server) + unit - sent.Sub(c.origin)

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.observed {
		if at < c.at {
			// An older reply than the last one: bring it to the same moment.
			low, high = low-diverged(c.at-at), high+diverged(c.at-at)
			at = c.at
		}
		oldLow, oldHigh := c.bounds(at)
		if low <= oldHigh && high >= oldLow {
			low, high = max(low, oldLow), min(high, oldHigh)
		} else {
			contradicts = true
		}
	}
	c.observed, c.at, c.low, c.high = true, at, low, high
	return contradicts
}

// Now returns the bounds of the current time of the exchange: it is not before
// earliest and not after latest. ok is false until the first Observe.
func (c *Clock) Now() (earliest, latest stamp.Time, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.observed {
		return 0, 0, false
	}
	now := time.Since(c.origin)
	low, high := c.bounds(now)
	return stamp.Time(now + low), stamp.Time(now + high), true
}

// Until returns how long to wait for the moment t to come on the exchange for
// certain, 0 if it has come. ok is false until the first Observe. A later
// Observe can only be taken into account by asking again.
func (c *Clock) Until(t stamp.Time) (wait time.Duration, ok bool) {
	earliest, _, ok := c.Now()
	if !ok || earliest >= t {
		return 0, ok
	}
	wait = time.Duration(t - earliest)
	// While we wait, the lower bound falls behind by the drift.
	return wait + diverged(wait)*2 + 1, true
}

// bounds returns low and high as they are at the moment now, not before c.at.
func (c *Clock) bounds(now time.Duration) (low, high time.Duration) {
	d := diverged(now - c.at)
	return c.low - d, c.high + d
}

func diverged(d time.Duration) time.Duration {
	return time.Duration(float64(d) * drift)
}
