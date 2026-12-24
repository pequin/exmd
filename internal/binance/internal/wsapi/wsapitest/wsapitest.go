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

// Package wsapitest checks the requests to WS-API of a venue against replies that
// were recorded.
package wsapitest

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pequin/wscl"

	"github.com/pequin/exmd/internal/binance/internal/fake"
	"github.com/pequin/exmd/internal/binance/internal/wire"
)

// URL is where the Exchange is.
const URL = "ws://exchange"

// Exchange answers requests with replies that were recorded.
type Exchange struct {
	Delay time.Duration // of the replies; set it before the first request

	server  fake.WebSocket
	replies map[string]map[string]jsontext.Value // by the method, and by the symbol if the parameters have one

	mu    sync.Mutex
	asked []string
	log   bytes.Buffer
}

// Run is a test in a bubble of synctest with an Exchange that has the replies of
// a file: {"request":"depth","reply":…} on every line. If a method is there more
// than once, the replies must tell the symbol, and the first one need not.
func Run(t *testing.T, file string, f func(t *testing.T, x *Exchange)) {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	x := &Exchange{replies: map[string]map[string]jsontext.Value{}}
	for line := range bytes.Lines(data) {
		var sample struct {
			Request string `json:"request"`
			Reply   struct {
				Status int            `json:"status"`
				Result jsontext.Value `json:"result"`
				Limits jsontext.Value `json:"rateLimits"`
			} `json:"reply"`
		}
		if err := json.Unmarshal(line, &sample); err != nil {
			t.Fatal(err)
		}
		var of struct {
			Symbol string `json:"symbol"`
		}
		_ = json.Unmarshal(sample.Reply.Result, &of) // a list has none
		if x.replies[sample.Request] == nil {
			x.replies[sample.Request] = map[string]jsontext.Value{}
		}
		x.replies[sample.Request][of.Symbol] = fmt.Appendf(nil, `"status":%d,"result":%s,"rateLimits":%s`, sample.Reply.Status, sample.Reply.Result, sample.Reply.Limits)
	}
	x.server.Message = func(c *fake.Conn, msg []byte) { x.message(t, c, msg) }
	synctest.Test(t, func(t *testing.T) { f(t, x) })
}

func (x *Exchange) message(t *testing.T, c *fake.Conn, msg []byte) {
	var q struct {
		ID     int64          `json:"id"`
		Method string         `json:"method"`
		Params jsontext.Value `json:"params"`
	}
	var of struct {
		Symbol string `json:"symbol"`
	}
	if err := json.Unmarshal(msg, &q); err != nil {
		t.Error(err)
		return
	}
	if q.Method == "time" { // it has to be right
		limits := x.any()
		c.Send(fmt.Sprintf(`{"id":%d,"status":200,"result":{"serverTime":%d},%s}`, q.ID, time.Now().UnixMilli(), limits[strings.LastIndex(limits, `"rateLimits"`):]))
		return
	}
	if err := json.Unmarshal(q.Params, &of); err != nil {
		t.Error(err)
	}
	if err := q.Params.Canonicalize(); err != nil {
		t.Error(err)
	}
	x.mu.Lock()
	x.asked = append(x.asked, q.Method+" "+string(q.Params))
	x.mu.Unlock()
	reply, ok := x.replies[q.Method][of.Symbol]
	if !ok {
		reply, ok = x.replies[q.Method][""]
	}
	if !ok {
		t.Errorf("no reply to %s", msg)
		return
	}
	time.AfterFunc(x.Delay, func() { c.Send(fmt.Sprintf(`{"id":%d,%s}`, q.ID, reply)) })
}

func (x *Exchange) any() string {
	for _, replies := range x.replies {
		for _, reply := range replies {
			return string(reply)
		}
	}
	return `"rateLimits":[]`
}

// Options are for the client.
func (x *Exchange) Options() []wscl.Option { return []wscl.Option{wscl.NetDialer(x.server.Dial)} }

// Paths returns what the clients have asked for when they connected.
func (x *Exchange) Paths() (all []string) {
	for _, c := range x.server.Conns() {
		all = append(all, c.URL)
	}
	return all
}

// Log is for the limiter. Check looks into it.
func (x *Exchange) Log() *slog.Logger {
	return slog.New(slog.NewTextHandler(lockedWriter{x}, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

type lockedWriter struct{ x *Exchange }

func (w lockedWriter) Write(p []byte) (int, error) {
	w.x.mu.Lock()
	defer w.x.mu.Unlock()
	return w.x.log.Write(p)
}

func (x *Exchange) take() (asked []string, log string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	asked, log = x.asked, x.log.String()
	x.asked = nil
	x.log.Reset()
	return asked, log
}

// Case is a method and what must come of it.
type Case struct {
	Do   func() (any, error)
	Asks string // the method and its parameters in the order of their names
	Call string // for the limiter: "ws-api/depth/5"
	Want any
}

// Check makes the request.
func (x *Exchange) Check(t *testing.T, c Case) {
	t.Helper()
	x.take()
	got, err := c.Do()
	if err != nil {
		t.Errorf("%s: %v", c.Asks, err)
		return
	}
	if !reflect.DeepEqual(got, c.Want) {
		t.Errorf("%s:\n%+v, want\n%+v", c.Asks, got, c.Want)
	}
	asked, log := x.take()
	if !slices.Equal(asked, []string{c.Asks}) {
		t.Errorf("asked for %s, want %s", asked, c.Asks)
	}
	if !strings.Contains(log, " call="+c.Call+" ") {
		t.Errorf("%s: the limiter has not been asked for %s", c.Asks, c.Call)
	}
}

// Wrong checks that a request with a wrong argument is not sent.
func (x *Exchange) Wrong(t *testing.T, name string, do func() (any, error)) {
	t.Helper()
	x.take()
	if v, err := do(); !errors.Is(err, wire.ErrArgument) {
		t.Errorf("%s: %+v, %v", name, v, err)
	}
	if asked, _ := x.take(); len(asked) != 0 {
		t.Errorf("%s: asked for %v", name, asked)
	}
}
