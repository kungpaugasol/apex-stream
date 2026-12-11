package chaos

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestToxiproxyReset(t *testing.T) {
	var (
		mu      sync.Mutex
		deleted []string
		enabled []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/proxies":
			_, _ = w.Write([]byte(`{
				"redis": {"name":"redis","listen":"0.0.0.0:16379","upstream":"redis:6379","enabled":false},
				"kafka": {"name":"kafka","listen":"0.0.0.0:19092","upstream":"kafka:9092","enabled":true}
			}`))
		case r.Method == http.MethodGet && r.URL.Path == "/proxies/redis/toxics":
			_, _ = w.Write([]byte(`[{"name":"redis_latency","type":"latency"}]`))
		case r.Method == http.MethodGet:
			_, _ = w.Write([]byte(`[]`))
		case r.Method == http.MethodDelete:
			mu.Lock()
			deleted = append(deleted, r.URL.Path)
			mu.Unlock()
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodPost && r.URL.Path == "/proxies/redis":
			var payload map[string]bool
			_ = json.NewDecoder(r.Body).Decode(&payload)
			if payload["enabled"] {
				mu.Lock()
				enabled = append(enabled, r.URL.Path)
				mu.Unlock()
			}
			_, _ = w.Write([]byte(`{}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer server.Close()

	client := NewToxiproxy(server.URL)
	if err := client.Reset(context.Background()); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	if len(deleted) != 1 || deleted[0] != "/proxies/redis/toxics/redis_latency" {
		t.Fatalf("deleted = %v, want the redis toxic", deleted)
	}
	if len(enabled) != 1 || enabled[0] != "/proxies/redis" {
		t.Fatalf("enabled = %v, want redis re-enabled", enabled)
	}
}

func TestToxiproxyProxiesAcceptsArray(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"name":"clickhouse","enabled":true}]`))
	}))
	defer server.Close()

	proxies, err := NewToxiproxy(server.URL).Proxies(context.Background())
	if err != nil {
		t.Fatalf("Proxies: %v", err)
	}
	if _, ok := proxies["clickhouse"]; !ok {
		t.Fatalf("proxies = %v, want clickhouse", proxies)
	}
}

func TestToxiproxyAddToxic(t *testing.T) {
	type requestBody struct {
		Name       string         `json:"name"`
		Type       string         `json:"type"`
		Stream     string         `json:"stream"`
		Attributes map[string]any `json:"attributes"`
	}
	var got requestBody
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/proxies/clickhouse/toxics" {
			body, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(body, &got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer server.Close()

	client := NewToxiproxy(server.URL)
	err := client.AddToxic(context.Background(), "clickhouse", Toxic{
		Name:   "slow",
		Type:   "latency",
		Stream: "downstream",
		Attributes: map[string]any{
			"latency": 200,
			"jitter":  25,
		},
	})
	if err != nil {
		t.Fatalf("AddToxic: %v", err)
	}
	if got.Name != "slow" || got.Type != "latency" || got.Stream != "downstream" {
		t.Fatalf("request = %+v", got)
	}
	if got.Attributes["latency"] != float64(200) {
		t.Fatalf("latency = %v, want 200", got.Attributes["latency"])
	}
}
