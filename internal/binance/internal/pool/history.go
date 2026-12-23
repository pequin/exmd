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
	"encoding/json/v2"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

// remembered is how many requests go into the log with a ban or status 429, to
// see who has used up the limit: we, or another process of the same IP.
const remembered = 100

// ended is a request that has ended.
type ended struct {
	at     time.Time
	call   Call
	pool   string
	cost   int
	used   int // in the pool, after it
	status int // 0: there was no reply
}

// history is the last requests of a venue.
type history struct {
	mu   sync.Mutex
	last []ended
}

func (h *history) add(e ended) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.last) == remembered {
		h.last = slices.Delete(h.last, 0, 1)
	}
	h.last = append(h.last, e)
}

func (h *history) recent(now time.Time) recent {
	h.mu.Lock()
	defer h.mu.Unlock()
	return recent{now, slices.Clone(h.last)}
}

// recent is the history as it goes into the log, the oldest first.
type recent struct {
	now  time.Time
	last []ended
}

func (r recent) MarshalJSON() ([]byte, error) {
	type line struct {
		Ago    string `json:"ago"`
		Pool   string `json:"pool"`
		Call   string `json:"call"`
		Cost   int    `json:"cost"`
		Used   int    `json:"used"`
		Status int    `json:"status"`
	}
	lines := make([]line, len(r.last))
	for i, e := range r.last {
		lines[i] = line{r.ago(e), e.pool, e.call.String(), e.cost, e.used, e.status}
	}
	return json.Marshal(lines)
}

func (r recent) String() string {
	var b strings.Builder
	for i, e := range r.last {
		if i > 0 {
			b.WriteString("; ")
		}
		fmt.Fprintf(&b, "%s ago %s %s cost %d used %d status %d", r.ago(e), e.pool, e.call, e.cost, e.used, e.status)
	}
	return b.String()
}

func (r recent) ago(e ended) string {
	return r.now.Sub(e.at).Round(time.Millisecond).String()
}
