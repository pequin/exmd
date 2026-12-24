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

// Package resttest is for the tests of the packages that tell what the requests
// to a host are.
package resttest

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/rscl"

	"github.com/pequin/exmd/internal/binance/internal/fake"
	"github.com/pequin/exmd/internal/binance/internal/rest"
	"github.com/pequin/exmd/internal/binance/internal/wire"
	"github.com/pequin/exmd/internal/journal"
)

// Exchange answers requests with replies that were recorded.
type Exchange struct {
	server  fake.HTTP
	replies map[string]string // by the last parts of the path

	mu    sync.Mutex
	asked []http.Request
	log   bytes.Buffer
}

// Run is a test in a bubble of synctest with an Exchange that has the replies of
// a file: {"request":"depth","reply":…} on every line.
func Run(t *testing.T, file string, f func(t *testing.T, x *Exchange)) {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	x := &Exchange{replies: map[string]string{}}
	for line := range bytes.Lines(data) {
		var sample struct {
			Request string         `json:"request"`
			Reply   jsontext.Value `json:"reply"`
		}
		if err := json.Unmarshal(line, &sample); err != nil {
			t.Fatal(err)
		}
		x.replies[sample.Request] = string(sample.Reply)
	}
	x.server.Handle = func(_, _ int, r *http.Request) fake.Answer {
		x.mu.Lock()
		defer x.mu.Unlock()
		x.asked = append(x.asked, *r)
		for name, reply := range x.replies {
			if strings.HasSuffix(r.URL.Path, "/"+name) {
				return fake.Answer{Status: 200, Body: reply}
			}
		}
		return fake.Answer{Status: 404}
	}
	// rscl keeps channels in a sync.Pool. Those of another bubble must not get
	// into this one, and two collections empty the pool.
	runtime.GC()
	runtime.GC()
	synctest.Test(t, func(t *testing.T) { f(t, x) })
}

// URL is where the Exchange is.
const URL = "http://exchange"

// Options are for the client.
func (x *Exchange) Options() []rscl.Option { return []rscl.Option{rscl.NetDialer(x.server.Dial)} }

// Log is for the limiter and the client. Check looks into it.
func (x *Exchange) Log() *slog.Logger {
	return slog.New(slog.NewJSONHandler(lockedWriter{x}, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

type lockedWriter struct{ x *Exchange }

func (w lockedWriter) Write(p []byte) (int, error) {
	w.x.mu.Lock()
	defer w.x.mu.Unlock()
	return w.x.log.Write(p)
}

// Asked returns the requests since the last call.
func (x *Exchange) Asked() []http.Request {
	x.mu.Lock()
	defer x.mu.Unlock()
	asked := x.asked
	x.asked = nil
	return asked
}

// records returns what has been logged since the last call.
func (x *Exchange) records(t *testing.T) (all []map[string]any) {
	t.Helper()
	x.mu.Lock()
	defer x.mu.Unlock()
	for line := range bytes.Lines(x.log.Bytes()) {
		var r map[string]any
		if err := json.Unmarshal(line, &r); err != nil {
			t.Fatal(err)
		}
		all = append(all, r)
	}
	x.log.Reset()
	return all
}

// Case is a method and what must come of it.
type Case struct {
	Name string // of the reply
	Do   func() (any, error)
	URI  string // what is asked for
	Call string // for the limiter: "fapi/depth/5"
	Want any

	// Fields of the reply that are not read. All others are, and without any of
	// them there must be an error.
	Ignored string

	// Fields whose names are data.
	Data string
}

// Do turns a method into what a Case wants.
func Do[T any](v T, err error) (any, error) { return v, err }

var names = regexp.MustCompile(`"([^"\\]+)":`)

// Check makes the request, and then again with every field of the reply renamed.
func (x *Exchange) Check(t *testing.T, c Case) {
	t.Helper()
	x.Asked()
	x.records(t)
	got, err := c.Do()
	if err != nil {
		t.Errorf("%s: %v", c.Name, err)
		return
	}
	if !reflect.DeepEqual(got, c.Want) {
		t.Errorf("%s:\n%+v, want\n%+v", c.Name, got, c.Want)
	}
	if asked := x.Asked(); len(asked) != 1 || asked[0].RequestURI != c.URI {
		t.Errorf("%s: asked for %v, want %s", c.Name, asked, c.URI)
	}
	if !slices.ContainsFunc(x.records(t), func(r map[string]any) bool { return r["msg"] == journal.Request && r[journal.Call] == c.Call }) {
		t.Errorf("%s: the limiter has not been asked for %s", c.Name, c.Call)
	}

	reply := x.replies[c.Name]
	defer func() { x.reply(c.Name, reply) }()
	seen := map[string]bool{}
	ignored, data := strings.Fields(c.Ignored), strings.Fields(c.Data)
	for _, m := range names.FindAllStringSubmatch(reply, -1) {
		field := m[1]
		if seen[field] || slices.Contains(data, field) {
			continue
		}
		seen[field] = true
		time.Sleep(2 * time.Minute) // for the limits, and for the log, which leaves out what is repeated
		x.reply(c.Name, strings.Replace(reply, m[0], `"renamed":`, 1))
		x.records(t)
		got, err := c.Do()
		if slices.Contains(ignored, field) {
			if err != nil || !reflect.DeepEqual(got, c.Want) {
				t.Errorf("%s without %s: %+v, %v", c.Name, field, got, err)
			}
			continue
		}
		if _, ok := errors.AsType[*wire.FormatError](err); !ok {
			t.Errorf("%s without %s: %+v, %v", c.Name, field, got, err)
		}
		if n := len(slices.DeleteFunc(x.records(t), func(r map[string]any) bool { return r["msg"] != journal.BadFormat })); n != 1 {
			t.Errorf("%s without %s: %d records", c.Name, field, n)
		}
	}
	for _, field := range slices.Concat(ignored, data) {
		if !strings.Contains(reply, `"`+field+`":`) {
			t.Errorf("%s has no %s", c.Name, field)
		}
	}
}

func (x *Exchange) reply(name, text string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.replies[name] = text
}

// Wrong checks that a request with a wrong argument is not sent.
func (x *Exchange) Wrong(t *testing.T, name string, do func() (any, error)) {
	t.Helper()
	x.Asked()
	if v, err := do(); !errors.Is(err, rest.ErrArgument) {
		t.Errorf("%s: %+v, %v", name, v, err)
	}
	if asked := x.Asked(); len(asked) != 0 {
		t.Errorf("%s: asked for %v", name, asked)
	}
}
