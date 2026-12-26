package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	sdk "github.com/coder/websocket"
)

func TestStandaloneWebSocketRequestAndBroadcast(t *testing.T) {
	life, cancel := context.WithCancel(t.Context())
	defer cancel()
	d, err := newDemo(life, "correct-demo-password")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		if err := d.close(ctx); err != nil {
			t.Error(err)
		}
	}()
	<-d.ready
	s := httptest.NewServer(d.handler)
	defer s.Close()
	res, err := http.Post(s.URL+"/demo/login", "application/json", strings.NewReader(`{"password":"correct-demo-password"}`))
	if err != nil {
		t.Fatal(err)
	}
	cookies := res.Cookies()
	_ = res.Body.Close()
	if len(cookies) != 1 || !cookies[0].HttpOnly {
		t.Fatal("missing opaque session")
	}
	ctx, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	c, _, err := sdk.Dial(ctx, "ws"+strings.TrimPrefix(s.URL, "http")+"/broadcast/ws?channel=demo", &sdk.DialOptions{Subprotocols: []string{"hypercube.broadcast.v1"}, HTTPHeader: http.Header{"Cookie": {cookies[0].String()}}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.CloseNow() }()
	_, raw, err := c.Read(ctx)
	if err != nil || !strings.Contains(string(raw), "stream.ready") {
		t.Fatal(string(raw), err)
	}
	if err = c.Write(ctx, sdk.MessageText, []byte(`{"type":"request","id":"1","action":"demo.send","data":{"text":"Hello"}}`)); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for len(got) < 2 {
		_, raw, err = c.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var frame struct {
			Type string `json:"type"`
		}
		if err = json.Unmarshal(raw, &frame); err != nil {
			t.Fatal(err)
		}
		got[frame.Type] = true
	}
	if !got["broadcast"] || !got["result"] {
		t.Fatal(got)
	}
}
