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

// Package stamp is the moment of time as exchanges report it. Exchanges send
// milliseconds or microseconds; stamp keeps nanoseconds.
package stamp

import (
	"errors"
	"math"
	"time"
)

// ErrRange: the moment is outside what Time can hold, the years 1677 to 2262.
var ErrRange = errors.New("stamp: time out of range")

// Time is a moment in nanoseconds since the Unix epoch. 0 means that the
// exchange did not report the time. Compare values with ==, < and >.
type Time int64

// Milli converts milliseconds since the Unix epoch. 0 stays "not reported":
// Binance sends 0 as nextFundingTime of a contract without funding.
func Milli(ms int64) (Time, error) {
	return scale(ms, time.Millisecond)
}

// Micro converts microseconds since the Unix epoch. 0 stays "not reported".
func Micro(us int64) (Time, error) {
	return scale(us, time.Microsecond)
}

func scale(n int64, unit time.Duration) (Time, error) {
	if limit := math.MaxInt64 / int64(unit); n > limit || n < -limit {
		return 0, ErrRange
	}
	return Time(n * int64(unit)), nil
}

// IsZero reports whether the exchange did not report the time.
func (t Time) IsZero() bool {
	return t == 0
}

// Time returns t as a time.Time in UTC, and the zero time.Time if the exchange
// did not report the time, so that IsZero agrees on both.
func (t Time) Time() time.Time {
	if t == 0 {
		return time.Time{}
	}
	return time.Unix(0, int64(t)).UTC()
}
