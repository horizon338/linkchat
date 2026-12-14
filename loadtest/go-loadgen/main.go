// LinkChat Go load generator: registers users, creates a group, opens one
// WebSocket per user, sends messages and reports send -> SEND_ACK latency,
// ACK rate, push/notify distribution. Mirrors a real client: pushes are
// acknowledged in batches, NOTIFY triggers a REST pull.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

type apiResponse[T any] struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    T      `json:"data"`
}

type loginData struct {
	UserID string `json:"userId"`
	Token  string `json:"token"`
}

type conversationData struct {
	ID string `json:"id"`
}

type message struct {
	ID             string `json:"id"`
	ConversationID string `json:"conversationId"`
	Seq            int64  `json:"seq"`
	ClientMsgID    string `json:"clientMsgId"`
}

type serverFrame struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

type ackData struct {
	ClientMsgID string `json:"clientMsgId"`
	MessageID   string `json:"messageId"`
	Seq         int64  `json:"seq"`
}

type pushData struct {
	Messages []message `json:"messages"`
}

type notifyData struct {
	ConversationID string `json:"conversationId"`
	LatestSeq      int64  `json:"latestSeq"`
}

type user struct {
	id    string
	token string
}

type stats struct {
	mu        sync.Mutex
	latencies []int64
	sent      int64
	acked     int64
	errors    int64
	pushMsgs  int64
	notifies  int64
	pullFails int64
}

func (s *stats) recordSent(n int) {
	s.mu.Lock()
	s.sent += int64(n)
	s.mu.Unlock()
}

func (s *stats) recordAck(latency time.Duration) {
	s.mu.Lock()
	s.acked++
	s.latencies = append(s.latencies, latency.Milliseconds())
	s.mu.Unlock()
}

func (s *stats) recordError() {
	s.mu.Lock()
	s.errors++
	s.mu.Unlock()
}

func (s *stats) recordPush(n int) {
	s.mu.Lock()
	s.pushMsgs += int64(n)
	s.mu.Unlock()
}

func (s *stats) recordNotify() {
	s.mu.Lock()
	s.notifies++
	s.mu.Unlock()
}

func (s *stats) recordPullFail() {
	s.mu.Lock()
	s.pullFails++
	s.mu.Unlock()
}

func main() {
	baseFlag := flag.String("base", "http://localhost:8080", "HTTP base URL")
	users := flag.Int("users", 20, "number of virtual users")
	duration := flag.Duration("duration", 60*time.Second, "send duration")
	interval := flag.Duration("interval", time.Second, "send interval per user")
	prefix := flag.String("prefix", "go", "username prefix")
	flag.Parse()

	base := *baseFlag
	client := &http.Client{Timeout: 10 * time.Second}
	suffix := fmt.Sprintf("%x", time.Now().UnixNano())

	registered := make([]user, 0, *users)
	for i := 0; i < *users; i++ {
		username := fmt.Sprintf("%s_%s_%d", *prefix, suffix, i)
		var data loginData
		if err := postJSON(client, base+"/api/auth/register", map[string]any{
			"username": username,
			"password": "123456",
			"nickname": fmt.Sprintf("go-%d", i),
		}, "", &data); err != nil {
			log.Fatalf("register %s: %v", username, err)
		}
		registered = append(registered, user{id: data.UserID, token: data.Token})
	}

	memberIDs := make([]string, 0, len(registered)-1)
	for i := 1; i < len(registered); i++ {
		memberIDs = append(memberIDs, registered[i].id)
	}
	var group conversationData
	if err := postJSON(client, base+"/api/conversations/group", map[string]any{
		"name":      "go-" + suffix,
		"memberIds": memberIDs,
	}, registered[0].token, &group); err != nil {
		log.Fatalf("create group: %v", err)
	}
	if group.ID == "" {
		log.Fatal("group id is empty")
	}
	log.Printf("users=%d conversation=%s", len(registered), group.ID)

	collector := &stats{}
	var wg sync.WaitGroup
	start := time.Now()
	for i := range registered {
		wg.Add(1)
		go runUser(&wg, base, client, &registered[i], group.ID, *interval, *duration, collector)
	}
	wg.Wait()
	elapsed := time.Since(start)

	collector.mu.Lock()
	defer collector.mu.Unlock()
	sort.Slice(collector.latencies, func(i, j int) bool { return collector.latencies[i] < collector.latencies[j] })
	ackRate := 0.0
	if collector.sent > 0 {
		ackRate = float64(collector.acked) / float64(collector.sent) * 100
	}
	log.Printf("elapsed=%s sent=%d acked=%d errors=%d ack_rate=%.2f%% push_messages=%d notifies=%d pull_failures=%d",
		elapsed.Round(time.Second), collector.sent, collector.acked, collector.errors, ackRate,
		collector.pushMsgs, collector.notifies, collector.pullFails)
	if len(collector.latencies) > 0 {
		log.Printf("ack latency p50=%dms p95=%dms p99=%dms max=%dms",
			percentile(collector.latencies, 50), percentile(collector.latencies, 95),
			percentile(collector.latencies, 99), collector.latencies[len(collector.latencies)-1])
	}
	if ackRate < 99.0 {
		os.Exit(2)
	}
}

func runUser(wg *sync.WaitGroup, base string, client *http.Client, u *user, conversationID string,
	interval, duration time.Duration, collector *stats) {
	defer wg.Done()

	wsBase := strings.Replace(base, "http://", "ws://", 1)
	wsBase = strings.Replace(wsBase, "https://", "wss://", 1)
	endpoint := wsBase + "/ws?token=" + url.QueryEscape(u.token)
	conn, _, err := websocket.DefaultDialer.Dial(endpoint, nil)
	if err != nil {
		collector.recordError()
		log.Printf("ws dial %s: %v", u.id, err)
		return
	}
	defer conn.Close()

	var writeMu sync.Mutex
	writeJSON := func(value any) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return conn.WriteJSON(value)
	}

	pending := map[string]time.Time{}
	var pendingMu sync.Mutex
	done := make(chan struct{})
	var closeOnce sync.Once
	stop := func() { closeOnce.Do(func() { close(done) }) }
	// Let in-flight sends receive their SEND_ACK before the connection closes.
	drainPending := func() {
		limit := time.Now().Add(2 * time.Second)
		for time.Now().Before(limit) {
			pendingMu.Lock()
			remaining := len(pending)
			pendingMu.Unlock()
			if remaining == 0 {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	var cursor atomic.Int64
	pulling := false
	var pullMu sync.Mutex

	go func() {
		defer stop()
		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var frame serverFrame
			if err := json.Unmarshal(raw, &frame); err != nil {
				continue
			}
			switch frame.Type {
			case "SEND_ACK":
				var data ackData
				_ = json.Unmarshal(frame.Data, &data)
				pendingMu.Lock()
				started, ok := pending[data.ClientMsgID]
				delete(pending, data.ClientMsgID)
				pendingMu.Unlock()
				if ok {
					collector.recordAck(time.Since(started))
				}
			case "PUSH":
				var data pushData
				_ = json.Unmarshal(frame.Data, &data)
				if len(data.Messages) == 0 {
					continue
				}
				ids := make([]string, 0, len(data.Messages))
				for _, m := range data.Messages {
					ids = append(ids, m.ID)
					if m.Seq > cursor.Load() {
						cursor.Store(m.Seq)
					}
				}
				collector.recordPush(len(ids))
				_ = writeJSON(map[string]any{
					"type": "ACK",
					"data": map[string]any{"ids": ids},
				})
			case "NOTIFY":
				var data notifyData
				_ = json.Unmarshal(frame.Data, &data)
				collector.recordNotify()
				pullMu.Lock()
				if !pulling {
					pulling = true
					go func() {
						defer func() {
							pullMu.Lock()
							pulling = false
							pullMu.Unlock()
						}()
						if err := pullDelta(client, base, u.token, conversationID, &cursor); err != nil {
							collector.recordPullFail()
						}
					}()
				}
				pullMu.Unlock()
			case "ERROR":
				collector.recordError()
			}
		}
	}()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	deadline := time.After(duration)
	heartbeat := time.NewTicker(20 * time.Second)
	defer heartbeat.Stop()

	for {
		select {
		case <-done:
			return
		case <-deadline:
			drainPending()
			return
		case <-heartbeat.C:
			_ = writeJSON(map[string]any{"type": "PING"})
		case <-ticker.C:
			clientMsgID := fmt.Sprintf("%s-%d-%d", u.id, time.Now().UnixNano(), time.Now().Unix()%1000)
			pendingMu.Lock()
			pending[clientMsgID] = time.Now()
			pendingMu.Unlock()
			collector.recordSent(1)
			if err := writeJSON(map[string]any{
				"type": "SEND",
				"data": map[string]any{
					"conversationId": conversationID,
					"clientMsgId":    clientMsgID,
					"type":           "TEXT",
					"content":        "loadgen " + clientMsgID,
				},
			}); err != nil {
				collector.recordError()
				return
			}
		}
	}
}

func pullDelta(client *http.Client, base, token, conversationID string, cursor *atomic.Int64) error {
	req, err := http.NewRequest(http.MethodGet,
		fmt.Sprintf("%s/api/conversations/%s/messages?afterSeq=%d&limit=200", base, conversationID, cursor.Load()), nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("pull status %d", resp.StatusCode)
	}
	var body apiResponse[[]message]
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return err
	}
	for _, m := range body.Data {
		if m.Seq > cursor.Load() {
			cursor.Store(m.Seq)
		}
	}
	return nil
}

func postJSON[T any](client *http.Client, endpoint string, payload any, token string, out *T) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status %d: %s", resp.StatusCode, string(body))
	}
	var parsed apiResponse[T]
	if err := json.Unmarshal(body, &parsed); err != nil {
		return err
	}
	if parsed.Code != 0 {
		return fmt.Errorf("api code %d: %s", parsed.Code, parsed.Message)
	}
	*out = parsed.Data
	return nil
}

func percentile(sorted []int64, p int) int64 {
	if len(sorted) == 0 {
		return 0
	}
	index := (len(sorted) - 1) * p / 100
	return sorted[index]
}
