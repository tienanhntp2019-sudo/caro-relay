package main

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	maxFrame       = 8192
	maxRooms       = 64
	codeAlphabet   = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
	codeLength     = 8
	waitForPeer    = 5 * time.Minute
	reconnectGrace = 75 * time.Second
	writeTimeout   = 5 * time.Second
	pongTimeout    = 65 * time.Second
	pingInterval   = 20 * time.Second
)

type frame struct {
	opcode int
	body   []byte
}

type event struct {
	Type     string `json:"type"`
	Protocol int    `json:"protocol,omitempty"`
	Room     string `json:"room,omitempty"`
	Role     string `json:"role,omitempty"`
	Code     string `json:"code,omitempty"`
	Resume   int    `json:"resume,omitempty"`
	Token    string `json:"token,omitempty"`
}

type client struct {
	socket    *websocket.Conn
	out       chan frame
	done      chan struct{}
	room      *room // guarded by relayServer.mu
	reconnect bool
}

// send is called with the relay lock held. A slow client cannot stall other rooms.
func (c *client) send(msg frame) {
	select {
	case c.out <- msg:
	default:
		c.socket.Close()
	}
}

func (c *client) notify(ev event) {
	body, _ := json.Marshal(ev)
	c.send(frame{opcode: websocket.TextMessage, body: body})
}

func (c *client) reject(code string) {
	c.notify(event{Type: "error", Code: code})
}

type room struct {
	code                  string
	host                  *client
	guest                 *client
	timer                 *time.Timer
	joined, recoverable   bool
	hostToken, guestToken string
}

type relayServer struct {
	connections chan struct{}
	mu          sync.Mutex
	rooms       map[string]*room
	grace       time.Duration // zero uses reconnectGrace
}

var upgrade = websocket.Upgrader{
	HandshakeTimeout: 5 * time.Second,
	CheckOrigin: func(r *http.Request) bool {
		return len(r.Header.Values("Origin")) == 0
	},
}

func (s *relayServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "Method not allowed.", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("X-Caro-Relay", "1")
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			w.Write([]byte("ok\n"))
		}
		return
	}
	if r.URL.Path != "/relay" {
		http.NotFound(w, r)
		return
	}
	if !websocket.IsWebSocketUpgrade(r) {
		http.Error(w, "CaroServer Relay v1 requires WebSocket.", http.StatusUpgradeRequired)
		return
	}
	select {
	case s.connections <- struct{}{}:
		defer func() { <-s.connections }()
	default:
		http.Error(w, "Server is full.", http.StatusServiceUnavailable)
		return
	}
	socket, err := upgrade.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	c := &client{socket: socket, out: make(chan frame, 32), done: make(chan struct{}),
		reconnect: r.URL.Query().Get("resume") == "1"}
	defer socket.Close()
	defer close(c.done)
	defer s.disconnect(c)

	// Queue the greeting before any room events can be generated for this client.
	hello := event{Type: "hello", Protocol: 1}
	if c.reconnect {
		hello.Resume = 1
	}
	c.notify(hello)
	go c.writeLoop()
	socket.SetReadLimit(maxFrame)
	socket.SetReadDeadline(time.Now().Add(pongTimeout))
	socket.SetPongHandler(func(string) error {
		return socket.SetReadDeadline(time.Now().Add(pongTimeout))
	})

	credits, previous := 120.0, time.Now()
	for {
		opcode, body, err := socket.ReadMessage()
		if err != nil {
			if websocket.IsCloseError(err, websocket.CloseNormalClosure) {
				s.mu.Lock()
				s.leave(c)
				s.mu.Unlock()
			}
			return
		}
		now := time.Now()
		credits = min(120, credits+now.Sub(previous).Seconds()*60)
		previous = now
		if credits < 1 {
			socket.WriteControl(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "message rate exceeded"),
				now.Add(writeTimeout))
			return
		}
		credits--
		s.handle(c, frame{opcode: opcode, body: body})
	}
}

func (c *client) writeLoop() {
	pings := time.NewTicker(pingInterval)
	defer pings.Stop()
	defer c.socket.Close()
	for {
		select {
		case <-c.done:
			return
		case msg := <-c.out:
			c.socket.SetWriteDeadline(time.Now().Add(writeTimeout))
			if c.socket.WriteMessage(msg.opcode, msg.body) != nil {
				return
			}
		case <-pings.C:
			if c.socket.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeTimeout)) != nil {
				return
			}
		}
	}
}

func (s *relayServer) handle(c *client, msg frame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if msg.opcode == websocket.BinaryMessage {
		if len(msg.body) == 0 {
			c.reject("invalid_request")
			return
		}
		if c.room == nil || !c.room.joined {
			c.reject("peer_unavailable")
			return
		}
		if peer := c.room.peer(c); peer != nil {
			peer.send(msg)
		}
		return
	}

	command := string(msg.body)
	switch {
	case command == "create":
		s.create(c)
	case command == "leave":
		roomCode := ""
		if c.room != nil {
			roomCode = c.room.code
		}
		s.leave(c)
		c.notify(event{Type: "left", Room: roomCode})
	case strings.HasPrefix(command, "join "):
		s.join(c, strings.ToUpper(command[len("join "):]))
	case strings.HasPrefix(command, "resume ") && c.reconnect:
		parts := strings.Split(command, " ")
		if len(parts) != 3 || len(parts[2]) != 32 {
			c.reject("invalid_request")
			return
		}
		s.resume(c, parts[1], parts[2])
	default:
		c.reject("invalid_request")
	}
}

func (s *relayServer) create(c *client) {
	if c.room != nil {
		c.reject("already_in_room")
		return
	}
	if len(s.rooms) >= maxRooms {
		c.reject("server_full")
		return
	}
	var code string
	for {
		var random [codeLength]byte
		if _, err := rand.Read(random[:]); err != nil {
			c.reject("server_unavailable")
			return
		}
		for i, b := range random {
			random[i] = codeAlphabet[b&31]
		}
		code = string(random[:])
		if s.rooms[code] == nil {
			break
		}
	}
	r := &room{code: code, host: c}
	if c.reconnect {
		r.hostToken = reconnectToken()
		if r.hostToken == "" {
			c.reject("server_unavailable")
			return
		}
	}
	s.rooms[code], c.room = r, r
	r.timer = time.AfterFunc(waitForPeer, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.rooms[code] == r && !r.joined {
			s.leave(c)
			c.notify(event{Type: "room_expired", Room: code})
		}
	})
	c.notify(event{Type: "created", Room: code, Role: "host", Token: r.hostToken})
}

func (s *relayServer) join(c *client, code string) {
	if c.room != nil {
		c.reject("already_in_room")
		return
	}
	if len(code) != codeLength || strings.Trim(code, codeAlphabet) != "" {
		c.reject("invalid_request")
		return
	}
	r := s.rooms[code]
	if r == nil {
		c.reject("room_not_found")
		return
	}
	if r.joined {
		c.reject("room_full")
		return
	}
	if c.reconnect && r.host.reconnect {
		r.guestToken = reconnectToken()
		if r.guestToken == "" {
			c.reject("server_unavailable")
			return
		}
		r.recoverable = true
	}
	r.stopTimer()
	r.joined = true
	r.guest, c.room = c, r
	c.notify(event{Type: "joined", Room: code, Role: "guest", Token: r.guestToken})
	paired := event{Type: "peer_joined", Room: code}
	if r.recoverable {
		paired.Resume = 1
	}
	r.host.notify(paired)
}

func reconnectToken() string {
	var secret [16]byte
	if _, err := rand.Read(secret[:]); err != nil {
		return ""
	}
	return hex.EncodeToString(secret[:])
}

func (r *room) peer(c *client) *client {
	if r.host == c {
		return r.guest
	}
	return r.host
}

func (r *room) stopTimer() {
	if r.timer != nil {
		r.timer.Stop()
		r.timer = nil
	}
}

func (s *relayServer) disconnect(c *client) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := c.room
	if r == nil {
		return
	}
	if !r.recoverable {
		s.leave(c)
		return
	}
	peer := r.peer(c)
	c.room = nil
	if r.host == c {
		r.host = nil
	} else {
		r.guest = nil
	}
	if peer != nil {
		peer.notify(event{Type: "peer_reconnecting", Room: r.code})
	}
	if r.timer == nil {
		grace := s.grace
		if grace == 0 {
			grace = reconnectGrace
		}
		var timer *time.Timer
		timer = time.AfterFunc(grace, func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.rooms[r.code] == r && r.timer == timer {
				s.closeRoom(r, "room_expired", nil)
			}
		})
		r.timer = timer
	}
}

func (s *relayServer) resume(c *client, code, token string) {
	if c.room != nil {
		c.reject("already_in_room")
		return
	}
	r := s.rooms[code]
	if r == nil || !r.recoverable {
		c.reject("room_not_found")
		return
	}
	var seat **client
	var role string
	switch {
	case subtle.ConstantTimeCompare([]byte(token), []byte(r.hostToken)) == 1:
		seat, role = &r.host, "host"
	case subtle.ConstantTimeCompare([]byte(token), []byte(r.guestToken)) == 1:
		seat, role = &r.guest, "guest"
	default:
		c.reject("room_not_found")
		return
	}
	if old := *seat; old != nil {
		old.room = nil
		old.socket.Close()
	}
	*seat, c.room = c, r
	peer := r.peer(c)
	if peer == nil {
		c.notify(event{Type: "resumed_waiting", Room: code, Role: role})
		return
	}
	r.stopTimer()
	c.notify(event{Type: "resumed", Room: code, Role: role})
	peer.notify(event{Type: "peer_resumed", Room: code})
}

func (s *relayServer) closeRoom(r *room, why string, departing *client) {
	delete(s.rooms, r.code)
	r.stopTimer()
	for _, player := range []*client{r.host, r.guest} {
		if player == nil {
			continue
		}
		player.room = nil
		if player != departing {
			player.notify(event{Type: why, Room: r.code})
		}
	}
}

func (s *relayServer) leave(c *client) {
	if c.room != nil {
		s.closeRoom(c.room, "peer_left", c)
	}
}
