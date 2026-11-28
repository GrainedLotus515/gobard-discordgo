package discordgo

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestShutdownCancelsAndJoinsOpeningHandshake(t *testing.T) {
	accepted, serverDone := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		defer close(serverDone)
		close(accepted)
		_, _, _ = conn.ReadMessage() // Deliberately never send Hello.
	}))
	defer server.Close()
	s, err := New("Bot fixture")
	if err != nil {
		t.Fatal(err)
	}
	s.gateway = "ws" + strings.TrimPrefix(server.URL, "http")
	opened := make(chan error, 1)
	go func() { opened <- s.Open() }()
	select {
	case <-accepted:
	case <-time.After(time.Second):
		t.Fatal("not connected")
	}
	closed := make(chan error, 1)
	go func() { closed <- s.Shutdown() }()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("shutdown did not interrupt handshake")
	}
	select {
	case err := <-opened:
		if err == nil {
			t.Fatal("canceled opening succeeded")
		}
	default:
		t.Fatal("shutdown did not join Open")
	}
	select {
	case <-serverDone:
	case <-time.After(time.Second):
		t.Fatal("socket retained")
	}
	if err := s.Open(); !errors.Is(err, ErrSessionClosed) {
		t.Fatal(err)
	}
	if err := s.Shutdown(); err != nil {
		t.Fatal(err)
	}
}

func TestShutdownWaitsForAcceptedEventAndRejectsNewWork(t *testing.T) {
	s, err := New("Bot fixture")
	if err != nil {
		t.Fatal(err)
	}
	started, finish, completed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	s.AddHandler(func(_ *Session, _ *MessageCreate) { close(started); <-finish; close(completed) })
	s.handleEvent(messageCreateEventType, &MessageCreate{Message: &Message{ID: "1"}})
	<-started
	closed := make(chan struct{})
	go func() { _ = s.Shutdown(); close(closed) }()
	select {
	case <-closed:
		t.Fatal("shutdown returned with callback running")
	case <-time.After(20 * time.Millisecond):
	}
	close(finish)
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("callback not joined")
	}
	select {
	case <-completed:
	default:
		t.Fatal("callback not finished")
	}
	if _, ok := s.beginGatewayWork(); ok {
		s.gatewayWorkers.Done()
		t.Fatal("work admitted after shutdown")
	}
}

func TestOpenCallerCancellationDoesNotWaitForHello(t *testing.T) {
	accepted := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		close(accepted)
		_, _, _ = conn.ReadMessage()
	}))
	defer server.Close()
	s, _ := New("Bot fixture")
	s.gateway = "ws" + strings.TrimPrefix(server.URL, "http")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	opened := make(chan error, 1)
	go func() { opened <- s.OpenContext(ctx) }()
	<-accepted
	cancel()
	select {
	case err := <-opened:
		if err == nil {
			t.Fatal("canceled open succeeded")
		}
	case <-time.After(time.Second):
		t.Fatal("canceled open stuck")
	}
	_ = s.Shutdown()
}

func TestOpenRejectedResumeReturnsAndNextOpenIdentifies(t *testing.T) {
	ops := make(chan int, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.WriteJSON(map[string]interface{}{"op": 10, "d": map[string]interface{}{"heartbeat_interval": 45000}})
		var request struct {
			Op int `json:"op"`
		}
		if err := conn.ReadJSON(&request); err != nil {
			return
		}
		ops <- request.Op
		if request.Op == 6 {
			_ = conn.WriteJSON(map[string]interface{}{"op": 9, "d": false})
		} else {
			_ = conn.WriteJSON(map[string]interface{}{"op": 0, "t": "READY", "s": 1, "d": map[string]interface{}{"session_id": "fresh", "user": map[string]interface{}{"id": "1"}}})
		}
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer server.Close()
	s, err := New("Bot fixture")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown()
	url := "ws" + strings.TrimPrefix(server.URL, "http")
	s.gateway, s.resumeGatewayURL, s.sessionID = url, url, "expired"
	atomic.StoreInt64(s.sequence, 42)

	opened := make(chan error, 1)
	go func() { opened <- s.Open() }()
	select {
	case err := <-opened:
		if !errors.Is(err, ErrInvalidSession) {
			t.Fatalf("rejected resume returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Open deadlocked on Op 9")
	}
	if op := <-ops; op != 6 {
		t.Fatalf("first open sent op %d, want resume", op)
	}
	s.RLock()
	retained := s.wsConn != nil || s.sessionID != "" || s.resumeGatewayURL != ""
	s.RUnlock()
	if retained || atomic.LoadInt64(s.sequence) != 0 {
		t.Fatal("rejected session retained socket or resume state")
	}

	if err := s.Open(); err != nil {
		t.Fatal(err)
	}
	if op := <-ops; op != 2 {
		t.Fatalf("second open sent op %d, want identify", op)
	}
}
