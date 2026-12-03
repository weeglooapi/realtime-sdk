// Command fake-gateway serves what the SDK talks to — the client side of the Weegloo realtime gateway and the token API of the
// Realtime service — for the SDK's end-to-end tests. Channels answer from memory instead of processors; tests steer it over /admin.
// It prints {"port": N} on its first line once it listens.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/centrifugal/centrifuge"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	appID           = "rt1"
	historySize     = 5
	historyTTL      = time.Hour
	maxSendData     = 20000
	statusAccepted  = 1
	statusDone      = 2
	statusBusy      = 3
	statusRejected  = 4
	statusDuplicate = 5

	// websocketMessageSizeLimit is the gateway's bound on one WebSocket message from a client.
	websocketMessageSizeLimit = 64 << 10

	// messageSaltBytes is the length of the salt a client may send with a message, from which the channel tags the message's answer.
	messageSaltBytes = 16
	// resultTagBytes is how much of the SHA-256 of a message's salt and id the tag of its answer holds.
	resultTagBytes = 9
)

type connectClaims struct {
	User     string `json:"sub"`
	IssuedAt int64  `json:"iat"`
	Expires  int64  `json:"exp"`
}

type subscriptionClaims struct {
	User     string   `json:"sub"`
	Channels []string `json:"chs"`
	Expires  int64    `json:"exp"`
}

type stats struct {
	Tokens                    int        `json:"tokens"`
	SubscriptionTokenRequests [][]string `json:"subscriptionTokenRequests"`
}

type claimedKey struct{}

type fake struct {
	mu          sync.Mutex
	node        *centrifuge.Node
	endpoint    string
	tokenTTL    time.Duration
	kickedAt    map[string]int64
	forbidden   map[string]bool
	failures    map[string]int
	sendModes   []string
	processed   map[string]bool
	joinData    map[string][]byte
	serverData  map[string][]byte
	resubscribe string
	stats       stats
}

func main() {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	f := &fake{endpoint: fmt.Sprintf("ws://127.0.0.1:%d/connection/websocket", port)}
	f.reset()
	node, err := centrifuge.New(centrifuge.Config{LogLevel: centrifuge.LogLevelError})
	if err != nil {
		log.Fatal(err)
	}
	f.node = node
	node.OnConnecting(f.onConnecting)
	node.OnConnect(f.onConnect)
	if err := node.Run(); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("{\"port\":%d}\n", port)
	_ = os.Stdout.Sync()
	log.Fatal(http.Serve(listener, f.routes()))
}

func (f *fake) routes() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/connection/websocket", centrifuge.NewWebsocketHandler(f.node, centrifuge.WebsocketConfig{CheckOrigin: func(*http.Request) bool { return true }, MessageSizeLimit: websocketMessageSizeLimit}))
	mux.HandleFunc("POST /v1/spaces/{space}/realtimes/{realtime}/tokens", f.createConnectionToken)
	mux.HandleFunc("POST /v1/spaces/{space}/realtimes/{realtime}/subscription-tokens", f.createSubscriptionToken)
	mux.HandleFunc("OPTIONS /v1/", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("POST /admin/{action}", f.admin)
	mux.HandleFunc("GET /admin/stats", f.readStats)
	if directory := os.Getenv("FAKE_GATEWAY_STATIC_DIR"); directory != "" {
		mux.Handle("GET /static/", http.StripPrefix("/static/", http.FileServer(http.Dir(directory))))
	}
	return allowBrowsers(mux)
}

// allowBrowsers answers CORS as the Realtime service does, so a page on another origin can call the token API.
func allowBrowsers(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
		w.Header().Set("Access-Control-Allow-Methods", "POST, GET, OPTIONS")
		next.ServeHTTP(w, r)
	})
}

func (f *fake) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tokenTTL = 10 * time.Minute
	f.kickedAt = map[string]int64{}
	f.forbidden = map[string]bool{}
	f.failures = map[string]int{}
	f.sendModes = nil
	f.processed = map[string]bool{}
	f.joinData = map[string][]byte{}
	f.serverData = map[string][]byte{}
	f.resubscribe = "push"
	f.stats = stats{SubscriptionTokenRequests: [][]string{}}
}

// --- Realtime service: token API ---

func (f *fake) createConnectionToken(w http.ResponseWriter, r *http.Request) {
	user, status := f.userOf(r)
	if status != 0 {
		writeError(w, status)
		return
	}
	now := time.Now()
	f.mu.Lock()
	f.stats.Tokens++
	expires := now.Add(f.tokenTTL)
	f.mu.Unlock()
	token := encodeToken("conn", connectClaims{User: user, IssuedAt: now.UnixMilli(), Expires: expires.UnixMilli()})
	writeJSON(w, map[string]any{"token": token, "expiresAt": expires.UTC().Format("2006-01-02T15:04:05.000Z"), "endpoint": f.endpoint})
}

func (f *fake) createSubscriptionToken(w http.ResponseWriter, r *http.Request) {
	user, status := f.userOf(r)
	if status != 0 {
		writeError(w, status)
		return
	}
	var body struct {
		Channels []string       `json:"channels"`
		Data     map[string]any `json:"data"`
	}
	if r.Header.Get("Content-Type") != "application/json" || json.NewDecoder(r.Body).Decode(&body) != nil || len(body.Channels) == 0 || len(body.Channels) > 20 {
		writeError(w, http.StatusBadRequest)
		return
	}
	allowed := allowedChannels(body.Channels, body.Data)
	f.mu.Lock()
	f.stats.SubscriptionTokenRequests = append(f.stats.SubscriptionTokenRequests, body.Channels)
	expires := time.Now().Add(f.tokenTTL)
	f.mu.Unlock()
	if len(allowed) == 0 {
		writeError(w, http.StatusForbidden)
		return
	}
	token := encodeToken("sub", subscriptionClaims{User: user, Channels: allowed, Expires: expires.UnixMilli()})
	writeJSON(w, map[string]any{"token": token, "expiresAt": expires.UTC().Format("2006-01-02T15:04:05.000Z"), "channels": allowed})
}

// userOf reads the member a Weegloo token names ("member-<id>"), or the HTTP status that refuses it.
func (f *fake) userOf(r *http.Request) (string, int) {
	bearer, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	user, isMember := strings.CutPrefix(bearer, "member-")
	if !ok || !isMember || user == "" {
		return "", http.StatusUnauthorized
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failures[user] > 0 {
		f.failures[user]--
		return "", http.StatusServiceUnavailable
	}
	if f.forbidden[user] {
		return "", http.StatusForbidden
	}
	return user, 0
}

func allowedChannels(channels []string, data map[string]any) []string {
	allowed := []string{}
	for _, channel := range channels {
		if strings.HasPrefix(channel, "private:open") || data["code"] == "letmein" {
			allowed = append(allowed, channel)
		}
	}
	return allowed
}

func writeJSON(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/vnd.com.weegloo.v1+json;charset=UTF-8")
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int) {
	w.Header().Set("Content-Type", "application/vnd.com.weegloo.v1+json;charset=UTF-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"requestId": "fake",
		"sys":       map[string]any{"id": "fake", "type": http.StatusText(status), "code": fmt.Sprintf("WGL%d001", status)},
		"reason":    fmt.Sprintf("refused with %d", status),
	})
}

// encodeToken shapes claims like a JWT whose signature part names the kind of token; nothing is signed.
func encodeToken(kind string, claims any) string {
	data, _ := json.Marshal(claims)
	return "e30." + base64.RawURLEncoding.EncodeToString(data) + "." + kind
}

func decodeClaims(token, kind string, claims any) error {
	parts := strings.Split(token, ".")
	if len(parts) != 3 || parts[2] != kind {
		return errors.New("wrong token kind")
	}
	data, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return err
	}
	return json.Unmarshal(data, claims)
}

// --- Gateway: connections ---

func (f *fake) onConnecting(ctx context.Context, e centrifuge.ConnectEvent) (centrifuge.ConnectReply, error) {
	var claims connectClaims
	if err := decodeClaims(e.Token, "conn", &claims); err != nil || claims.User == "" {
		return centrifuge.ConnectReply{}, centrifuge.DisconnectInvalidToken
	}
	if f.isExpiredOrKicked(claims) {
		return centrifuge.ConnectReply{}, centrifuge.ErrorTokenExpired
	}
	reply := centrifuge.ConnectReply{
		Context:           context.WithValue(ctx, claimedKey{}, e.Channels),
		Credentials:       &centrifuge.Credentials{UserID: claims.User, ExpireAt: claims.Expires / 1000},
		ClientSideRefresh: true,
	}
	if f.resubscribeMode() == "reply" {
		reply.Subscriptions = f.claimedSubscriptions(e.Channels)
	}
	return reply, nil
}

func (f *fake) onConnect(client *centrifuge.Client) {
	client.OnRefresh(func(e centrifuge.RefreshEvent, cb centrifuge.RefreshCallback) { cb(f.refresh(e.Token)) })
	client.OnSubscribe(func(e centrifuge.SubscribeEvent, cb centrifuge.SubscribeCallback) { cb(f.subscribe(client, e)) })
	client.OnSubRefresh(func(e centrifuge.SubRefreshEvent, cb centrifuge.SubRefreshCallback) { cb(f.subRefresh(client, e)) })
	client.OnRPC(func(e centrifuge.RPCEvent, cb centrifuge.RPCCallback) { f.rpc(client, e, cb) })
	client.OnPresence(func(e centrifuge.PresenceEvent, cb centrifuge.PresenceCallback) {
		cb(centrifuge.PresenceReply{}, presenceRefusalOf(e.Channel))
	})
	client.OnPresenceStats(func(e centrifuge.PresenceStatsEvent, cb centrifuge.PresenceStatsCallback) {
		cb(centrifuge.PresenceStatsReply{}, presenceRefusalOf(e.Channel))
	})
	client.OnUnsubscribe(func(centrifuge.UnsubscribeEvent) {})
	if f.resubscribeMode() == "push" {
		f.pushClaimed(client)
	}
}

func (f *fake) isExpiredOrKicked(claims connectClaims) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return claims.Expires <= time.Now().UnixMilli() || claims.IssuedAt < f.kickedAt[claims.User]
}

func (f *fake) refresh(token string) (centrifuge.RefreshReply, error) {
	var claims connectClaims
	if err := decodeClaims(token, "conn", &claims); err != nil {
		return centrifuge.RefreshReply{}, centrifuge.DisconnectInvalidToken
	}
	if f.isExpiredOrKicked(claims) {
		return centrifuge.RefreshReply{Expired: true}, nil
	}
	return centrifuge.RefreshReply{ExpireAt: claims.Expires / 1000}, nil
}

func (f *fake) resubscribeMode() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.resubscribe
}

func (f *fake) claimedSubscriptions(channels []string) map[string]centrifuge.SubscribeOptions {
	subscriptions := map[string]centrifuge.SubscribeOptions{}
	for _, channel := range channels {
		subscriptions[channel] = f.serverSubscribeOptions(channel)
	}
	return subscriptions
}

// pushClaimed subscribes a reconnected client again, after its connect reply, to the server-side channels it listed.
func (f *fake) pushClaimed(client *centrifuge.Client) {
	claimed, _ := client.Context().Value(claimedKey{}).([]string)
	if len(claimed) == 0 {
		return
	}
	go func() {
		time.Sleep(100 * time.Millisecond)
		for _, channel := range claimed {
			options := f.serverSubscribeOptions(channel)
			_ = client.Subscribe(channel, centrifuge.WithSubscribeData(options.Data), centrifuge.WithRecovery(true), centrifuge.WithEmitPresence(true))
		}
	}()
}

func (f *fake) serverSubscribeOptions(channel string) centrifuge.SubscribeOptions {
	f.mu.Lock()
	defer f.mu.Unlock()
	return centrifuge.SubscribeOptions{Data: f.serverData[channel], EnableRecovery: true, EmitPresence: true}
}

// --- Gateway: subscriptions ---

func (f *fake) subscribe(client *centrifuge.Client, e centrifuge.SubscribeEvent) (centrifuge.SubscribeReply, error) {
	namespace, ok := namespaceOf(e.Channel)
	if !ok {
		return centrifuge.SubscribeReply{}, centrifuge.ErrorPermissionDenied
	}
	switch namespace {
	case "chat":
		return centrifuge.SubscribeReply{Options: f.channelOptions(e, true)}, nil
	case "norec":
		return centrifuge.SubscribeReply{Options: f.channelOptions(e, false)}, nil
	case "private":
		return f.subscribePrivate(client, e)
	case "refuse":
		return centrifuge.SubscribeReply{}, &centrifuge.Error{Code: 403, Message: "kicked"}
	default:
		return centrifuge.SubscribeReply{}, &centrifuge.Error{Code: 403, Message: "no namespace"}
	}
}

func (f *fake) channelOptions(e centrifuge.SubscribeEvent, recovery bool) centrifuge.SubscribeOptions {
	return centrifuge.SubscribeOptions{
		Data:           f.joinDataOf(e.Channel, e.Data),
		EnableRecovery: recovery,
		EmitPresence:   true,
		EmitJoinLeave:  true,
		PushJoinLeave:  e.JoinLeave,
	}
}

func (f *fake) joinDataOf(channel string, subscribed []byte) []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	if data, ok := f.joinData[channel]; ok {
		return data
	}
	return subscribed
}

func (f *fake) subscribePrivate(client *centrifuge.Client, e centrifuge.SubscribeEvent) (centrifuge.SubscribeReply, error) {
	claims, err := f.verifySubscription(client, e.Channel, e.Token)
	if err != nil {
		return centrifuge.SubscribeReply{}, err
	}
	options := f.channelOptions(e, true)
	options.ExpireAt = claims.Expires / 1000
	return centrifuge.SubscribeReply{Options: options, ClientSideRefresh: true}, nil
}

func (f *fake) subRefresh(client *centrifuge.Client, e centrifuge.SubRefreshEvent) (centrifuge.SubRefreshReply, error) {
	claims, err := f.verifySubscription(client, e.Channel, e.Token)
	if errors.Is(err, centrifuge.ErrorTokenExpired) {
		return centrifuge.SubRefreshReply{Expired: true}, nil
	}
	if err != nil {
		return centrifuge.SubRefreshReply{}, err
	}
	return centrifuge.SubRefreshReply{ExpireAt: claims.Expires / 1000}, nil
}

func (f *fake) verifySubscription(client *centrifuge.Client, channel, token string) (subscriptionClaims, error) {
	var claims subscriptionClaims
	if token == "" || decodeClaims(token, "sub", &claims) != nil || claims.User != client.UserID() {
		return claims, centrifuge.ErrorPermissionDenied
	}
	if claims.Expires <= time.Now().UnixMilli() {
		return claims, centrifuge.ErrorTokenExpired
	}
	for _, granted := range claims.Channels {
		if appID+":"+granted == channel {
			return claims, nil
		}
	}
	return claims, centrifuge.ErrorPermissionDenied
}

func namespaceOf(channel string) (string, bool) {
	rest, ok := strings.CutPrefix(channel, appID+":")
	if !ok {
		return "", false
	}
	namespace, _, ok := strings.Cut(rest, ":")
	return namespace, ok
}

func presenceRefusalOf(channel string) error {
	if namespace, _ := namespaceOf(channel); namespace == "chat" {
		return nil
	}
	return centrifuge.ErrorPermissionDenied
}

// --- Gateway: the RPC method "send" ---

func (f *fake) rpc(client *centrifuge.Client, e centrifuge.RPCEvent, cb centrifuge.RPCCallback) {
	if e.Method != "send" {
		cb(centrifuge.RPCReply{}, centrifuge.ErrorMethodNotFound)
		return
	}
	channel, messageID, data, salt, err := decodeClientSend(e.Data)
	if _, inApp := namespaceOf(channel); err != nil || !inApp {
		cb(centrifuge.RPCReply{}, centrifuge.ErrorBadRequest)
		return
	}
	if len(data) > maxSendData {
		cb(centrifuge.RPCReply{}, centrifuge.ErrorLimitExceeded)
		return
	}
	if len(salt) != 0 && len(salt) != messageSaltBytes {
		cb(centrifuge.RPCReply{}, centrifuge.ErrorBadRequest)
		return
	}
	if !client.IsSubscribed(channel) {
		cb(centrifuge.RPCReply{Data: encodeReply(statusRejected, nil, "not joined")}, nil)
		return
	}
	f.handleSend(client.UserID()+"|"+channel+"|"+messageID, channel, resultTagOf(salt, messageID), data, cb)
}

// handleSend answers a message as a channel does; the publications that answer it carry its result tag.
func (f *fake) handleSend(key, channel, resultTag string, data []byte, cb centrifuge.RPCCallback) {
	mode, duplicate := f.nextSend(key)
	switch {
	case duplicate:
		cb(centrifuge.RPCReply{Data: encodeReply(statusDuplicate, nil, "")}, nil)
	case mode == "busy":
		cb(centrifuge.RPCReply{Data: encodeReply(statusBusy, nil, "")}, nil)
	case mode == "reject":
		cb(centrifuge.RPCReply{Data: encodeReply(statusRejected, nil, "nope")}, nil)
	case mode == "accept":
		f.remember(key)
		cb(centrifuge.RPCReply{Data: encodeReply(statusAccepted, nil, "")}, nil)
		go func() { time.Sleep(50 * time.Millisecond); f.publish(channel, data, resultTag) }()
	case mode == "drop-reply":
		f.remember(key)
		f.publish(channel, data, resultTag)
	default:
		f.remember(key)
		f.publish(channel, data, resultTag)
		cb(centrifuge.RPCReply{Data: encodeReply(statusDone, data, "")}, nil)
	}
}

// resultTagOf is the tag the channel puts on the publications that answer a message: the first resultTagBytes of the SHA-256 of
// the salt and the id, in unpadded base64url. A message without a salt or an id gets none.
func resultTagOf(salt []byte, messageID string) string {
	if len(salt) == 0 || messageID == "" {
		return ""
	}
	sum := sha256.Sum256(append(append([]byte(nil), salt...), messageID...))
	return base64.RawURLEncoding.EncodeToString(sum[:resultTagBytes])
}

// nextSend takes the mode the tests queued for the next send, and tells whether the message was already processed.
func (f *fake) nextSend(key string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.processed[key] {
		return "", true
	}
	if len(f.sendModes) == 0 {
		return "normal", false
	}
	mode := f.sendModes[0]
	f.sendModes = f.sendModes[1:]
	return mode, false
}

func (f *fake) remember(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.processed[key] = true
}

// publish sends a publication to the channel, with the result tag of the message it answers in the tag "mid" when it answers one.
func (f *fake) publish(channel string, data []byte, resultTag string) {
	options := []centrifuge.PublishOption{centrifuge.WithHistory(historySize, historyTTL)}
	if resultTag != "" {
		options = append(options, centrifuge.WithTags(map[string]string{"mid": resultTag}))
	}
	if _, err := f.node.Publish(channel, data, options...); err != nil {
		log.Printf("publish %s: %v", channel, err)
	}
}

func decodeClientSend(b []byte) (channel, messageID string, data, salt []byte, err error) {
	for len(b) > 0 {
		number, wireType, n := protowire.ConsumeTag(b)
		if n < 0 {
			return "", "", nil, nil, protowire.ParseError(n)
		}
		b = b[n:]
		switch {
		case number == 1 && wireType == protowire.BytesType:
			channel, n = protowire.ConsumeString(b)
		case number == 2 && wireType == protowire.BytesType:
			messageID, n = protowire.ConsumeString(b)
		case number == 3 && wireType == protowire.BytesType:
			var value []byte
			value, n = protowire.ConsumeBytes(b)
			data = append([]byte(nil), value...)
		case number == 4 && wireType == protowire.BytesType:
			var value []byte
			value, n = protowire.ConsumeBytes(b)
			salt = append([]byte(nil), value...)
		default:
			n = protowire.ConsumeFieldValue(number, wireType, b)
		}
		if n < 0 {
			return "", "", nil, nil, protowire.ParseError(n)
		}
		b = b[n:]
	}
	return channel, messageID, data, salt, nil
}

func encodeReply(status int, data []byte, reason string) []byte {
	b := protowire.AppendTag(nil, 1, protowire.VarintType)
	b = protowire.AppendVarint(b, uint64(status))
	if len(data) > 0 {
		b = protowire.AppendTag(b, 2, protowire.BytesType)
		b = protowire.AppendBytes(b, data)
	}
	if reason != "" {
		b = protowire.AppendTag(b, 3, protowire.BytesType)
		b = protowire.AppendString(b, reason)
	}
	return b
}

// --- /admin: what the tests steer ---

func (f *fake) admin(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	user, channel := query.Get("user"), appID+":"+query.Get("channel")
	data, _ := hex.DecodeString(query.Get("data"))
	var err error
	switch r.PathValue("action") {
	case "reset":
		f.reset()
	case "token-ttl":
		f.setTokenTTL(query.Get("ms"))
	case "fail-tokens":
		f.withLock(func() { f.failures[user], _ = strconv.Atoi(query.Get("count")) })
	case "forbid":
		f.withLock(func() { f.forbidden[user] = true })
	case "send-modes":
		f.withLock(func() { f.sendModes = strings.Split(query.Get("modes"), ",") })
	case "join-data":
		f.withLock(func() { f.joinData[channel] = data })
	case "resubscribe-mode":
		f.withLock(func() { f.resubscribe = query.Get("mode") })
	case "publish":
		f.publish(channel, data, query.Get("mid"))
	case "drop":
		err = f.node.Disconnect(user, centrifuge.WithCustomDisconnect(centrifuge.DisconnectForceReconnect))
	case "kick":
		f.withLock(func() { f.kickedAt[user] = time.Now().UnixMilli() })
		err = f.node.Disconnect(user, centrifuge.WithCustomDisconnect(centrifuge.DisconnectStateInvalidated))
	case "disconnect":
		code, _ := strconv.Atoi(query.Get("code"))
		err = f.node.Disconnect(user, centrifuge.WithCustomDisconnect(centrifuge.Disconnect{Code: uint32(code), Reason: query.Get("reason")}))
	case "unsubscribe":
		code, _ := strconv.Atoi(query.Get("code"))
		err = f.node.Unsubscribe(user, channel, centrifuge.WithCustomUnsubscribe(centrifuge.Unsubscribe{Code: uint32(code), Reason: query.Get("reason")}))
	case "server-kick":
		code, _ := strconv.Atoi(query.Get("code"))
		err = f.kickFromServerChannel(user, channel, query.Get("reason"), uint32(code))
	case "server-subscribe":
		f.withLock(func() { f.serverData[channel] = data })
		err = f.node.Subscribe(user, channel, centrifuge.WithSubscribeData(data), centrifuge.WithRecovery(query.Get("recover") == "1"), centrifuge.WithEmitPresence(true))
	default:
		http.NotFound(w, r)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// kickFromServerChannel tells the user's connections why, and with which code when one is given, before ending their server-side
// subscription, as the gateway does.
func (f *fake) kickFromServerChannel(user, channel, reason string, code uint32) error {
	message := encodeServerUnsubscribe(channel, reason, code)
	for _, client := range f.node.Hub().UserConnections(user) {
		if err := client.Send(message); err != nil {
			return err
		}
	}
	return f.node.Unsubscribe(user, channel, centrifuge.WithCustomUnsubscribe(centrifuge.Unsubscribe{Code: max(code, 2000), Reason: reason}))
}

// encodeServerUnsubscribe writes a ServerMessage holding a ServerUnsubscribe (client.proto), without the code when it is 0.
func encodeServerUnsubscribe(channel, reason string, code uint32) []byte {
	inner := protowire.AppendTag(nil, 1, protowire.BytesType)
	inner = protowire.AppendString(inner, channel)
	inner = protowire.AppendTag(inner, 2, protowire.BytesType)
	inner = protowire.AppendString(inner, reason)
	if code != 0 {
		inner = protowire.AppendTag(inner, 3, protowire.VarintType)
		inner = protowire.AppendVarint(inner, uint64(code))
	}
	outer := protowire.AppendTag(nil, 1, protowire.BytesType)
	return protowire.AppendBytes(outer, inner)
}

func (f *fake) setTokenTTL(ms string) {
	value, _ := strconv.Atoi(ms)
	f.withLock(func() { f.tokenTTL = time.Duration(value) * time.Millisecond })
}

func (f *fake) withLock(change func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change()
}

func (f *fake) readStats(w http.ResponseWriter, _ *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	writeJSON(w, f.stats)
}
