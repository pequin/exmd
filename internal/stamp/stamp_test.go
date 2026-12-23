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

package stamp

import (
	"math"
	"testing"
	"time"
)

func TestConversion(t *testing.T) {
	const maxMilli, maxMicro = math.MaxInt64 / 1_000_000, math.MaxInt64 / 1_000
	for _, c := range []struct {
		name    string
		convert func(int64) (Time, error)
		in      int64
		want    Time
		err     error
	}{
		{"milli", Milli, 1798021052946, 1798021052946000000, nil},
		{"milli: deliveryDate of a Binance perpetual", Milli, 4133404800000, 4133404800000000000, nil},
		{"milli: not reported", Milli, 0, 0, nil},
		{"milli: before the epoch", Milli, -1, -1_000_000, nil},
		{"milli: last", Milli, maxMilli, maxMilli * 1_000_000, nil},
		{"milli: first", Milli, -maxMilli, -maxMilli * 1_000_000, nil},
		{"milli: too late", Milli, maxMilli + 1, 0, ErrRange},
		{"milli: too early", Milli, -maxMilli - 1, 0, ErrRange},
		{"milli: microseconds by mistake", Milli, 1798021052946123, 0, ErrRange},
		{"micro", Micro, 1798021052946123, 1798021052946123000, nil},
		{"micro: not reported", Micro, 0, 0, nil},
		{"micro: last", Micro, maxMicro, maxMicro * 1_000, nil},
		{"micro: too late", Micro, maxMicro + 1, 0, ErrRange},
		{"micro: too early", Micro, math.MinInt64, 0, ErrRange},
	} {
		if got, err := c.convert(c.in); got != c.want || err != c.err {
			t.Errorf("%s: %d, %v; want %d, %v", c.name, got, err, c.want, c.err)
		}
	}
}

func TestTime(t *testing.T) {
	got, err := Micro(1798021052946123)
	if err != nil {
		t.Fatal(err)
	}
	if want := time.Date(2026, 12, 23, 10, 17, 32, 946123000, time.UTC); got.Time() != want {
		t.Errorf("Time() = %v, want %v", got.Time(), want)
	}
	if got.IsZero() || got.Time().IsZero() {
		t.Error("a reported time is zero")
	}
	if zero := Time(0); !zero.IsZero() || !zero.Time().IsZero() {
		t.Error("a time that was not reported is not zero")
	}
}
