package main

import (
	"github.com/gorilla/websocket"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHealth(t *testing.T) {
	server := &relayServer{}
	for _, tc := range []struct {
		method string
		status int
		body   string
	}{
		{http.MethodGet, http.StatusOK, "ok\n"},
		{http.MethodHead, http.StatusOK, ""},
		{http.MethodPost, http.StatusMethodNotAllowed, "Method not allowed.\n"},
	} {
		t.Run(tc.method, func(t *testing.T) {
			rec := httptest.NewRecorder()
			server.ServeHTTP(rec, httptest.NewRequest(tc.method, "/healthz", nil))
			if rec.Code != tc.status || rec.Body.String() != tc.body {
				t.Fatalf("status %d, body %q", rec.Code, rec.Body.String())
			}
			if tc.status == http.StatusOK {
				if rec.Header().Get("X-Caro-Relay") != "1" || rec.Header().Get("Cache-Control") != "no-store" {
					t.Fatal("missing relay version or cache header")
				}
			} else if rec.Header().Get("Allow") != "GET, HEAD" {
				t.Fatal("missing Allow header")
			}
		})
	}
}

func TestReconnectRetainsSeatsAndForwardsVietnamese(t *testing.T) {
	base := testRelay(t, time.Second)
	host, guest, room, hostToken, guestToken := newPair(t, base)
	if hostToken == guestToken {
		t.Fatal("seats share a token")
	}

	guest.Close() // unexpected loss
	expectEvent(t, host, "peer_reconnecting")
	wrong := dialRelay(t, base, true)
	writeFrame(t, wrong, websocket.TextMessage, "join "+room)
	if got := expectEvent(t, wrong, "error"); got.Code != "room_full" {
		t.Fatal(got)
	}
	writeFrame(t, wrong, websocket.TextMessage, "resume "+room+" "+strings.Repeat("0", 32))
	if got := expectEvent(t, wrong, "error"); got.Code != "room_not_found" {
		t.Fatal(got)
	}

	guest = dialRelay(t, base, true)
	writeFrame(t, guest, websocket.TextMessage, "resume "+room+" "+guestToken)
	if got := expectEvent(t, guest, "resumed"); got.Room != room || got.Role != "guest" {
		t.Fatal(got)
	}
	expectEvent(t, host, "peer_resumed")
	msg := "Chào bạn! Mình đã trở lại. Tiếp tục nhé?"
	writeFrame(t, guest, websocket.BinaryMessage, msg)
	if opcode, received, err := host.ReadMessage(); err != nil || opcode != websocket.BinaryMessage || string(received) != msg {
		t.Fatalf("forwarded %d %q %v", opcode, received, err)
	}

	writeFrame(t, guest, websocket.TextMessage, "leave")
	expectEvent(t, host, "peer_left")
	expectEvent(t, guest, "left")
	writeFrame(t, wrong, websocket.TextMessage, "resume "+room+" "+hostToken)
	expectEvent(t, wrong, "error")
}

func TestReconnectWhenBothConnectionsDrop(t *testing.T) {
	base := testRelay(t, time.Second)
	host, guest, room, hostToken, guestToken := newPair(t, base)
	host.Close()
	expectEvent(t, guest, "peer_reconnecting")
	guest.Close()
	// Wait for the relay to process the second socket close before testing the empty room.
	deadline := time.Now().Add(500 * time.Millisecond)
	for {
		probe := dialRelay(t, base, true)
		writeFrame(t, probe, websocket.TextMessage, "resume "+room+" "+hostToken)
		probe.SetReadDeadline(time.Now().Add(time.Second))
		var ev event
		if err := probe.ReadJSON(&ev); err != nil {
			t.Fatal(err)
		}
		if ev.Type == "resumed_waiting" {
			host = probe
			break
		}
		probe.Close()
		if ev.Type != "resumed" || time.Now().After(deadline) {
			t.Fatal(ev)
		}
		time.Sleep(5 * time.Millisecond)
	}
	guest = dialRelay(t, base, true)
	writeFrame(t, guest, websocket.TextMessage, "resume "+room+" "+guestToken)
	expectEvent(t, guest, "resumed")
	expectEvent(t, host, "peer_resumed")
}

func TestReconnectExpiresAndLegacyLeavesImmediately(t *testing.T) {
	base := testRelay(t, 300*time.Millisecond)
	host, guest, room, _, guestToken := newPair(t, base)
	guest.Close()
	expectEvent(t, host, "peer_reconnecting")
	expectEvent(t, host, "room_expired")
	guest = dialRelay(t, base, true)
	writeFrame(t, guest, websocket.TextMessage, "resume "+room+" "+guestToken)
	expectEvent(t, guest, "error")

	host = dialRelay(t, base, false)
	guest = dialRelay(t, base, true)
	writeFrame(t, host, websocket.TextMessage, "create")
	room = expectEvent(t, host, "created").Room
	writeFrame(t, guest, websocket.TextMessage, "join "+room)
	if got := expectEvent(t, guest, "joined"); got.Token != "" {
		t.Fatal("legacy room is recoverable")
	}
	if got := expectEvent(t, host, "peer_joined"); got.Resume != 0 {
		t.Fatal(got)
	}
	guest.Close()
	expectEvent(t, host, "peer_left")
}

func testRelay(t *testing.T, grace time.Duration) string {
	t.Helper()
	s := httptest.NewServer(&relayServer{rooms: make(map[string]*room), connections: make(chan struct{}, 16), grace: grace})
	t.Cleanup(s.Close)
	return "ws" + strings.TrimPrefix(s.URL, "http") + "/relay"
}

func dialRelay(t *testing.T, url string, reconnect bool) *websocket.Conn {
	t.Helper()
	if reconnect {
		url += "?resume=1"
	}
	c, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	hello := expectEvent(t, c, "hello")
	if hello.Protocol != 1 || (hello.Resume == 1) != reconnect {
		t.Fatal(hello)
	}
	return c
}

func newPair(t *testing.T, base string) (*websocket.Conn, *websocket.Conn, string, string, string) {
	t.Helper()
	host, guest := dialRelay(t, base, true), dialRelay(t, base, true)
	writeFrame(t, host, websocket.TextMessage, "create")
	made := expectEvent(t, host, "created")
	writeFrame(t, guest, websocket.TextMessage, "join "+made.Room)
	joined := expectEvent(t, guest, "joined")
	if len(made.Token) != 32 || len(joined.Token) != 32 || expectEvent(t, host, "peer_joined").Resume != 1 {
		t.Fatal("missing reconnection capability or token")
	}
	return host, guest, made.Room, made.Token, joined.Token
}

func expectEvent(t *testing.T, c *websocket.Conn, kind string) event {
	t.Helper()
	c.SetReadDeadline(time.Now().Add(3 * time.Second))
	var got event
	if err := c.ReadJSON(&got); err != nil {
		t.Fatal(err)
	}
	if got.Type != kind {
		t.Fatalf("event type %q, want %q", got.Type, kind)
	}
	return got
}

func writeFrame(t *testing.T, c *websocket.Conn, opcode int, text string) {
	t.Helper()
	if err := c.WriteMessage(opcode, []byte(text)); err != nil {
		t.Fatal(err)
	}
}
