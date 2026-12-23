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
	"math"
	"runtime/debug"
	"runtime/metrics"
	"time"
)

// shortage is what the machine is short of.
type shortage struct {
	processor bool
	memory    bool
	late      time.Duration // the most that the last ticks were late
}

const (
	// A goroutine that should have run by now and has not is the best sign of a
	// processor with too much to do, whoever has given it that: we, or another
	// process. A single delay means nothing.
	tooLate  = 50 * time.Millisecond
	lateOf   = 8 // ticks
	lateMost = 3

	// Of the limit that the user has set with GOMEMLIMIT. Above that the garbage
	// collector would take the processor for itself.
	tooFull = 0.85
)

// machine returns a function that is to be called every tick.
func machine() func() shortage {
	var ring [lateOf]time.Duration
	i, last := 0, time.Now()
	sample := []metrics.Sample{{Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"}}
	return func() shortage {
		now := time.Now()
		ring[i%lateOf] = max(0, now.Sub(last)-tick)
		i++
		last = now

		var s shortage
		n := 0
		for _, d := range ring {
			s.late = max(s.late, d)
			if d >= tooLate {
				n++
			}
		}
		s.processor = n >= lateMost
		if limit := debug.SetMemoryLimit(-1); limit != math.MaxInt64 {
			metrics.Read(sample)
			used := sample[0].Value.Uint64() - sample[1].Value.Uint64()
			s.memory = float64(used) > tooFull*float64(limit)
		}
		return s
	}
}
