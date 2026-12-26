package main

import (
	"context"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
)

func TestDemoRequiresOpaqueCookie(t *testing.T) {
	d, err := newDemo(t.Context(), "correct-example-password")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := d.close(ctx); err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-d.ready:
	case <-time.After(time.Second):
		t.Fatal("not ready")
	}
	head := func(cookie string) int {
		r := httptest.NewRequest("HEAD", "http://example.test/broadcast/events?channel=demo&user=demo", nil)
		if cookie != "" {
			r.Header.Set("Cookie", cookie)
		}
		w := httptest.NewRecorder()
		d.handler.ServeHTTP(w, r)
		return w.Code
	}
	if got := head(""); got != 401 {
		t.Fatal(got)
	}
	r := httptest.NewRequest("POST", "http://example.test/demo/login", strings.NewReader(`{"password":"correct-example-password"}`))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	d.handler.ServeHTTP(w, r)
	cookies := w.Result().Cookies()
	if w.Code != 204 || len(cookies) != 1 || !cookies[0].HttpOnly || cookies[0].Value == "demo" {
		t.Fatalf("code=%d cookie count=%d", w.Code, len(cookies))
	}
	if got := head(cookies[0].String()); got != 204 {
		t.Fatal(got)
	}
	r = httptest.NewRequest("POST", "http://example.test/demo/publish", strings.NewReader(`{"changed":true}`))
	r.Header.Set("Content-Type", "application/json")
	r.AddCookie(cookies[0])
	w = httptest.NewRecorder()
	d.handler.ServeHTTP(w, r)
	if w.Code != 204 {
		t.Fatal(w.Code)
	}
}

func TestDemoRejectsCrossOriginLogin(t *testing.T) {
	d, err := newDemo(t.Context(), "correct-example-password")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = d.close(context.Background()) }()
	r := httptest.NewRequest("POST", "http://example.test/demo/login", strings.NewReader(`{"password":"correct-example-password"}`))
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Origin", "http://evil.test")
	w := httptest.NewRecorder()
	d.handler.ServeHTTP(w, r)
	if w.Code != 403 {
		t.Fatal(w.Code)
	}
}

type blockingBody struct{ entered, release chan struct{} }

func (b *blockingBody) Read([]byte) (int, error) { close(b.entered); <-b.release; return 0, io.EOF }
func TestDemoCloseRetainsFanoutWhileHTTPHandlerRuns(t *testing.T) {
	d, err := newDemo(t.Context(), "correct-example-password")
	if err != nil {
		t.Fatal(err)
	}
	login := httptest.NewRequest("POST", "http://example.test/demo/login", strings.NewReader(`{"password":"correct-example-password"}`))
	login.Header.Set("Content-Type", "application/json")
	out := httptest.NewRecorder()
	d.handler.ServeHTTP(out, login)
	cookies := out.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatal(out.Code)
	}
	body := &blockingBody{make(chan struct{}), make(chan struct{})}
	request := httptest.NewRequest("POST", "http://example.test/demo/publish", body)
	request.Header.Set("Content-Type", "application/json")
	request.AddCookie(cookies[0])
	done := make(chan struct{})
	go func() { defer close(done); d.handler.ServeHTTP(httptest.NewRecorder(), request) }()
	<-body.entered
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	closeErr := d.close(ctx)
	service, err := broadcast.NewService(broadcast.Options{Publisher: d.fanout})
	if err != nil {
		t.Error(err)
	} else if err = service.Publish(t.Context(), broadcast.Event{Channel: "demo", Name: "state.changed", Data: []byte(`{}`)}); err != nil {
		t.Errorf("fanout released with live HTTP handler: %v", err)
	}
	close(body.release)
	<-done
	if closeErr == nil {
		t.Error("Close reported success with a live HTTP handler")
	}
	if err = d.close(t.Context()); err != nil {
		t.Fatal(err)
	}
}
