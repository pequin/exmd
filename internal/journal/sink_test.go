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

package journal

import (
	"errors"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestSink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var got []Event
		block := make(chan struct{})
		s := NewSink(slog.LevelInfo, func(e Event) {
			<-block
			mu.Lock()
			defer mu.Unlock()
			got = append(got, e)
		})
		log := New(s.Logger()).With(Venue, "spot")
		begin := time.Now()
		log.Debug(Request)
		log.Error(Banned, Host, "api", Err, errors.New("no way"))
		log.WithGroup("g").Info(Load, "a", 1)
		for range 5 {
			log.Warn(Lost, Reason, "broken") // the first at once, the others in one
		}
		time.Sleep(2 * interval)
		if len(got) > 0 {
			t.Error("the function has not returned yet")
		}
		close(block)
		synctest.Wait()
		mu.Lock()
		var text []string
		for _, e := range got {
			text = append(text, e.String())
		}
		if want := []string{
			`ERROR banned venue=spot host=api err="no way"`, "INFO load venue=spot g.a=1",
			"WARN connection lost venue=spot reason=broken", "WARN connection lost venue=spot reason=broken repeated=4",
		}; !slices.Equal(text, want) {
			t.Errorf("%q, want %q", text, want)
		}
		if e := got[0]; !e.Time.Equal(begin) || e.Time.Location() != time.UTC || e.Record().Message != Banned || e.Record().NumAttrs() != 3 {
			t.Errorf("%+v", e)
		}
		got = nil
		mu.Unlock()

		log.Info(Connected)
		s.Close()
		if len(got) != 1 {
			t.Errorf("%d events at the end, want 1", len(got))
		}
		log.Info(Connected)
		s.Close()
		synctest.Wait()
		if len(got) != 1 {
			t.Error("an event after the end")
		}
	})
}

// TestOpen: what has been left out because it was repeated is told at the end.
func TestOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got []string
		log, s := Open(slog.LevelInfo, func(e Event) { got = append(got, e.String()) })
		for range 3 {
			log.Warn(Lost)
			log.Error(BadFormat)
		}
		s.Close()
		if want := []string{"WARN connection lost", `ERROR unexpected format`, "WARN connection lost repeated=2", "ERROR unexpected format repeated=2"}; !slices.Equal(got, want) {
			t.Errorf("%q, want %q", got, want)
		}
		time.Sleep(2 * interval)
	})
	if log, s := Open(slog.LevelInfo, nil); log == nil || s != nil {
		t.Error("no function, and something to close")
	}
}

// TestSinkFull: a user who does not take the events.
func TestSinkFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got []Event
		block := make(chan struct{})
		s := NewSink(slog.LevelInfo, func(e Event) { <-block; got = append(got, e) })
		log := s.Logger()
		log.Info(Load)
		synctest.Wait() // it has that one
		for range most + 7 {
			log.Info(Load)
		}
		close(block)
		s.Close()
		last := got[len(got)-1]
		if len(got) != most+2 || last.String() != "WARN events left out events=7" {
			t.Errorf("%d events, the last %v", len(got), last)
		}
	})
}
