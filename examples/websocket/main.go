// A standalone memory WebSocket server. It uses no Hypercube application or database.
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
	"github.com/go-hypercube/hypercube-broadcast/websocket"
)

type demo struct {
	handler http.Handler
	fanout  *memory.Fanout
	gateway *websocket.Gateway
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
	authenticate := func(_ context.Context, r *http.Request) (websocket.Identity, error) {
		cookie, err := r.Cookie("demo_session")
		if err != nil || subtle.ConstantTimeCompare([]byte(cookie.Value), []byte(token)) != 1 {
			return websocket.Identity{}, websocket.ErrUnauthenticated
		}
		return websocket.Identity{Subject: "demo"}, nil
	}
	authorize := func(_ context.Context, id websocket.Identity, channel string) error {
		if id.Subject != "demo" || channel != "demo" {
			return websocket.ErrForbidden
		}
		return nil
	}
	service, err := broadcast.NewService(broadcast.Options{Publisher: fanout})
	if err != nil {
		_ = d.close(context.Background())
		return nil, err
	}
	var once sync.Once
	o := websocket.DefaultOptions()
	o.Authenticate = authenticate
	o.Authorize = authorize
	o.AuthorizeMessage = func(_ context.Context, id websocket.Identity, r websocket.Request) error {
		if id.Subject != "demo" {
			return websocket.ErrForbidden
		}
		return nil
	}
	o.Handler = websocket.MessageHandlerFunc(func(ctx context.Context, id websocket.Identity, r websocket.Request) (json.RawMessage, error) {
		if r.Action != "demo.send" {
			return nil, websocket.ErrUnknownAction
		}
		if err := service.Publish(ctx, broadcast.Event{Channel: "demo", Name: "demo.message", Data: r.Data}); err != nil {
			return nil, err
		}
		return json.RawMessage(`{"ok":true}`), nil
	})
	o.OnHealth = func(_ context.Context, h websocket.Health) {
		if h.State == websocket.HealthConnected {
			once.Do(func() { close(d.ready) })
		}
	}
	d.gateway, err = websocket.New(fanout, o)
	if err != nil {
		_ = fanout.Close(context.Background())
		return nil, err
	}
	if err = d.gateway.Start(life); err != nil {
		_ = d.gateway.Close(context.Background())
		_ = fanout.Close(context.Background())
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(demoHTML))
	})
	mux.Handle("/broadcast/ws", d.gateway)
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
		slog.Error("memory WebSocket example stopped", "error", strings.ReplaceAll(err.Error(), "\n", " "))
		os.Exit(1)
	}
}

const demoHTML = `<!doctype html><html lang="en"><meta charset="utf-8"><title>Memory WebSocket demo</title><main><h1>WebSocket demo</h1><p>One process; no replay. Refresh state after reconnect. A lost reply has an unknown outcome.</p><form id="login"><label>Demo password <input id="password" type="password" required></label><button>Connect</button></form><form id="message"><label>Text <input id="text" maxlength="1000" required></label><button id="send" disabled>Send</button></form><pre id="state" role="status"></pre></main><script>
let socket,id=0;const state=document.querySelector('#state'),send=document.querySelector('#send');
document.querySelector('#login').onsubmit=async e=>{e.preventDefault();send.disabled=true;socket?.close();const response=await fetch('/demo/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({password:document.querySelector('#password').value})});document.querySelector('#password').value='';if(!response.ok){state.textContent='Login failed';return}id=0;socket=new WebSocket((location.protocol==='https:'?'wss://':'ws://')+location.host+'/broadcast/ws?channel=demo','hypercube.broadcast.v1');socket.onmessage=e=>{state.textContent=e.data;const frame=JSON.parse(e.data);if(frame.type==='stream.ready')send.disabled=false};socket.onclose=()=>{send.disabled=true;state.textContent='Disconnected. Any unresolved request has an unknown outcome.'}};
document.querySelector('#message').onsubmit=e=>{e.preventDefault();if(socket?.readyState===WebSocket.OPEN)socket.send(JSON.stringify({type:'request',id:String(++id),action:'demo.send',data:{text:document.querySelector('#text').value}}))};
</script></html>`
