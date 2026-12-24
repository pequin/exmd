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

package roster

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

type want struct{ data, from int }

// TestRoster: symbols come and go, and so does what is wanted of them.
func TestRoster(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var log []string
		write := func(format string, a ...any) {
			mu.Lock()
			defer mu.Unlock()
			log = append(log, fmt.Sprintf(format, a...))
		}
		see := func(what string, want ...string) {
			t.Helper()
			synctest.Wait()
			mu.Lock()
			defer mu.Unlock()
			slices.Sort(log)
			slices.Sort(want)
			if !slices.Equal(log, want) {
				t.Errorf("%s: %q, want %q", what, log, want)
			}
			log = nil
		}
		ready := make(chan struct{})
		r := Open(Config[string, want]{
			Name: func(s *string) string { return strings.ToUpper(*s) }, Data: func(w want) uint32 { return uint32(w.data) },
			List: func(all []string) { write("list %v", all) }, Done: func(l []string) { write("done %v", l) },
			Set:  func(s *string, w want, on, off uint32) { write("%s %d: on %b off %b", *s, w.from, on, off) },
			Gone: func(s *string) { write("gone %s", *s) }, Back: func(s *string) { write("back %s", *s) }, Forget: func(s *string) { write("forget %s", *s) },
			Linger: time.Minute, Ready: ready,
		})
		all := func(w want) { r.Follow(func(*string) want { return w }) }
		all(want{1, 7})
		see("no list yet")
		r.Update([]string{"a", "b"})
		see("not ready", "list [a b]")
		close(ready)
		see("now it is", "a 7: on 1 off 0", "b 7: on 1 off 0", "done [a b]")
		all(want{6, 8})
		see("other data", "a 8: on 110 off 1", "b 8: on 110 off 1", "done [a b]")
		r.Follow(func(s *string) want {
			defer func() { *s = "z" }() // it is only a copy
			if *s == "a" {
				return want{}
			}
			return want{6, 9}
		})
		see("one is not wanted", "a 0: on 0 off 110", "done [b]")
		r.Update([]string{"a", "b", "c"})
		see("a new one", "list [a b c]", "c 9: on 110 off 0", "done [b c]")
		r.Update([]string{"a"})
		time.Sleep(30 * time.Second)
		r.Update([]string{"a", "c"})
		time.Sleep(20 * time.Second)
		see("two have gone, and one is back", "list [a]", "gone b", "gone c", "done []", "list [a c]", "back c", "done [c]")
		r.Update([]string{"a"})
		time.Sleep(20 * time.Second)
		see("the first is over", "list [a]", "gone c", "done []", "b 0: on 0 off 110", "forget b", "done []")
		time.Sleep(time.Minute)
		see("and the other", "c 0: on 0 off 110", "forget c", "done []")
		time.Sleep(time.Hour)
		see("nothing more")
		r.Close()
		r.Update([]string{"d"})
		all(want{1, 1})
		see("the end")
		var bits []uint32
		Bits(0b10110, func(b uint32) { bits = append(bits, b) })
		if !slices.Equal(bits, []uint32{2, 4, 16}) {
			t.Error(bits)
		}
	})
}
