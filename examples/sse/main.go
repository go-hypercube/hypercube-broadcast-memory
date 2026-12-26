// A standalone memory SSE server. It uses no Hypercube application or database.
package main

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"mime"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	memory "github.com/go-hypercube/hypercube-broadcast-memory"
	"github.com/go-hypercube/hypercube-broadcast/sse"
)

type demo struct {
	handler http.Handler
	fanout  *memory.Fanout
	gateway *sse.Gateway
	ready   chan struct{}
	mu      sync.Mutex
	active  int
	closing bool
	joined  chan struct{}
}

// newDemo seeds an opaque demonstration session in immutable server state.
// Successful finite login supplies it as an HttpOnly cookie; query IDs do not.
func newDemo(life context.Context, password string) (*demo, error) {
	if len(password) < 12 {
		return nil, errors.New("set BROADCAST_DEMO_PASSWORD to at least 12 characters")
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return nil, err
	}
	token := hex.EncodeToString(raw)
	fanout, err := memory.New(broadcast.FanoutOptions{Namespace: "standalone-demo"})
	if err != nil {
		return nil, err
	}
	d := &demo{fanout: fanout, ready: make(chan struct{}), joined: make(chan struct{})}
	authenticate := func(_ context.Context, r *http.Request) (sse.Identity, error) {
		cookie, err := r.Cookie("demo_session")
		if err != nil || subtle.ConstantTimeCompare([]byte(cookie.Value), []byte(token)) != 1 {
			return sse.Identity{}, sse.ErrUnauthenticated
		}
		return sse.Identity{Subject: "demo"}, nil
	}
	authorize := func(_ context.Context, id sse.Identity, channel string) error {
		if id.Subject != "demo" || channel != "demo" {
			return sse.ErrForbidden
		}
		return nil
	}
	var once sync.Once
	o := sse.DefaultOptions()
	o.Authenticate = authenticate
	o.Authorize = authorize
	o.OnHealth = func(_ context.Context, h sse.Health) {
		if h.State == sse.HealthConnected {
			once.Do(func() { close(d.ready) })
		}
	}
	d.gateway, err = sse.New(fanout, o)
	if err != nil {
		_ = fanout.Close(context.Background())
		return nil, err
	}
	if err = d.gateway.Start(life); err != nil {
		_ = d.gateway.Close(context.Background())
		_ = fanout.Close(context.Background())
		return nil, err
	}
	service, err := broadcast.NewService(broadcast.Options{Publisher: fanout})
	if err != nil {
		_ = d.close(context.Background())
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle("/broadcast/events", d.gateway)
	post := func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method != "POST" {
			w.Header().Set("Allow", "POST")
			http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
			return false
		}
		scheme := "http"
		if r.TLS != nil {
			scheme = "https"
		}
		if origins := r.Header.Values("Origin"); len(origins) > 1 || len(origins) == 1 && origins[0] != scheme+"://"+r.Host {
			http.Error(w, "Forbidden", http.StatusForbidden)
			return false
		}
		kind, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || kind != "application/json" {
			http.Error(w, "Unsupported Media Type", http.StatusUnsupportedMediaType)
			return false
		}
		return true
	}
	mux.HandleFunc("/demo/login", func(w http.ResponseWriter, r *http.Request) {
		if !post(w, r) {
			return
		}
		var body struct {
			Password string `json:"password"`
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&body) != nil || subtle.ConstantTimeCompare([]byte(body.Password), []byte(password)) != 1 {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		http.SetCookie(w, &http.Cookie{Name: "demo_session", Value: token, Path: "/", HttpOnly: true, Secure: r.TLS != nil, SameSite: http.SameSiteLaxMode})
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/demo/publish", func(w http.ResponseWriter, r *http.Request) {
		if !post(w, r) {
			return
		}
		id, err := authenticate(r.Context(), r)
		if err != nil {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		if err = authorize(r.Context(), id, "demo"); err != nil {
			http.Error(w, "Forbidden", http.StatusForbidden)
			return
		}
		var data json.RawMessage
		if err = json.NewDecoder(http.MaxBytesReader(w, r.Body, 65536)).Decode(&data); err != nil {
			http.Error(w, "Bad Request", http.StatusBadRequest)
			return
		}
		idRaw := make([]byte, 16)
		if _, err = rand.Read(idRaw); err != nil {
			http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
			return
		}
		err = service.Publish(r.Context(), broadcast.Event{ID: hex.EncodeToString(idRaw), Channel: "demo", Name: "state.changed", Time: time.Now().UTC(), Data: data})
		if err != nil {
			http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	d.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		d.mu.Lock()
		if d.closing {
			d.mu.Unlock()
			http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
			return
		}
		d.active++
		d.mu.Unlock()
		defer func() {
			d.mu.Lock()
			defer d.mu.Unlock()
			d.active--
			if d.closing && d.active == 0 {
				close(d.joined)
			}
		}()
		mux.ServeHTTP(w, r)
	})
	return d, nil
}

func (d *demo) close(ctx context.Context) error {
	d.mu.Lock()
	if !d.closing {
		d.closing = true
		if d.active == 0 {
			close(d.joined)
		}
	}
	d.mu.Unlock()
	if err := d.gateway.Close(ctx); err != nil {
		return err
	}
	select {
	case <-d.joined:
	case <-ctx.Done():
		return ctx.Err()
	}
	return d.fanout.Close(ctx)
}

func run(parent context.Context, address, password string) error {
	life, cancelLife := context.WithCancel(parent)
	defer cancelLife()
	d, err := newDemo(life, password)
	if err != nil {
		return err
	}
	server := &http.Server{Addr: address, Handler: d.handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, MaxHeaderBytes: 8192}
	served := make(chan error, 1)
	go func() { served <- server.ListenAndServe() }()
	select {
	case <-life.Done():
	case err = <-served:
		served = nil
	}
	cancelLife()
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	shutdownErr := server.Shutdown(shutdown)
	if shutdownErr != nil {
		_ = server.Close()
	}
	if served != nil {
		serveErr := <-served
		if !errors.Is(serveErr, http.ErrServerClosed) {
			err = errors.Join(err, serveErr)
		}
	}
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	return errors.Join(err, shutdownErr, d.close(shutdown))
}

func main() {
	address := flag.String("listen", "127.0.0.1:8080", "explicit HTTP listener")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *address, os.Getenv("BROADCAST_DEMO_PASSWORD")); err != nil {
		slog.Error("memory SSE example stopped", "error", strings.ReplaceAll(err.Error(), "\n", " "))
		os.Exit(1)
	}
}
