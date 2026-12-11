package chaos

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"
)

// Toxiproxy is the HTTP API version the runner is written against. The server
// returns either an object or an array for /proxies depending on its version;
// the client accepts both.
type Toxiproxy struct {
	baseURL string
	http    *http.Client
}

// Proxy is the subset of a Toxiproxy proxy the runner needs.
type Proxy struct {
	Name     string `json:"name"`
	Listen   string `json:"listen"`
	Upstream string `json:"upstream"`
	Enabled  bool   `json:"enabled"`
}

// Toxic is a Toxiproxy toxic definition.
type Toxic struct {
	Name       string         `json:"name"`
	Type       string         `json:"type"`
	Stream     string         `json:"stream,omitempty"`
	Attributes map[string]any `json:"attributes,omitempty"`
}

// NewToxiproxy returns a client for the Toxiproxy API at baseURL.
func NewToxiproxy(baseURL string) *Toxiproxy {
	return &Toxiproxy{
		baseURL: strings.TrimRight(baseURL, "/"),
		http:    &http.Client{Timeout: 10 * time.Second},
	}
}

// WithHTTP replaces the underlying HTTP client. It is used by tests.
func (t *Toxiproxy) WithHTTP(client *http.Client) *Toxiproxy {
	if client != nil {
		t.http = client
	}
	return t
}

// Wait blocks until the Toxiproxy API answers or the context expires.
func (t *Toxiproxy) Wait(ctx context.Context) error {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	var lastErr error
	for {
		if _, err := t.Proxies(ctx); err == nil {
			return nil
		} else {
			lastErr = err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("chaos: toxiproxy not reachable at %s: %w", t.baseURL, lastErr)
		case <-ticker.C:
		}
	}
}

// Proxies returns all proxies keyed by name.
func (t *Toxiproxy) Proxies(ctx context.Context) (map[string]Proxy, error) {
	body, err := t.do(ctx, http.MethodGet, "/proxies", nil)
	if err != nil {
		return nil, err
	}
	var byName map[string]Proxy
	if err := json.Unmarshal(body, &byName); err == nil {
		return byName, nil
	}
	var list []Proxy
	if err := json.Unmarshal(body, &list); err != nil {
		return nil, fmt.Errorf("chaos: decode proxies: %w", err)
	}
	out := make(map[string]Proxy, len(list))
	for _, proxy := range list {
		out[proxy.Name] = proxy
	}
	return out, nil
}

// ProxyNames returns the proxy names in sorted order.
func (t *Toxiproxy) ProxyNames(ctx context.Context) ([]string, error) {
	proxies, err := t.Proxies(ctx)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(proxies))
	for name := range proxies {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

// Reset removes every toxic and enables every proxy. It is the baseline state a
// scenario starts and ends in.
func (t *Toxiproxy) Reset(ctx context.Context) error {
	proxies, err := t.Proxies(ctx)
	if err != nil {
		return err
	}
	var errs []error
	names := make([]string, 0, len(proxies))
	for name := range proxies {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		toxics, err := t.Toxics(ctx, name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, toxic := range toxics {
			if err := t.RemoveToxic(ctx, name, toxic.Name); err != nil && !isNotFound(err) {
				errs = append(errs, err)
			}
		}
		if !proxies[name].Enabled {
			if err := t.Enable(ctx, name); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// Toxics returns the toxics attached to proxy.
func (t *Toxiproxy) Toxics(ctx context.Context, proxy string) ([]Toxic, error) {
	body, err := t.do(ctx, http.MethodGet, "/proxies/"+proxy+"/toxics", nil)
	if err != nil {
		return nil, err
	}
	var toxics []Toxic
	if err := json.Unmarshal(body, &toxics); err != nil {
		return nil, fmt.Errorf("chaos: decode toxics for %s: %w", proxy, err)
	}
	return toxics, nil
}

// Disable cuts a proxy link.
func (t *Toxiproxy) Disable(ctx context.Context, proxy string) error {
	return t.setEnabled(ctx, proxy, false)
}

// Enable restores a proxy link.
func (t *Toxiproxy) Enable(ctx context.Context, proxy string) error {
	return t.setEnabled(ctx, proxy, true)
}

func (t *Toxiproxy) setEnabled(ctx context.Context, proxy string, enabled bool) error {
	payload := map[string]bool{"enabled": enabled}
	_, err := t.do(ctx, http.MethodPost, "/proxies/"+proxy, payload)
	if err != nil {
		return fmt.Errorf("chaos: set proxy %s enabled=%t: %w", proxy, enabled, err)
	}
	return nil
}

// AddToxic attaches a toxic to a proxy.
func (t *Toxiproxy) AddToxic(ctx context.Context, proxy string, toxic Toxic) error {
	_, err := t.do(ctx, http.MethodPost, "/proxies/"+proxy+"/toxics", toxic)
	if err != nil {
		return fmt.Errorf("chaos: add toxic %s to %s: %w", toxic.Name, proxy, err)
	}
	return nil
}

// RemoveToxic detaches a toxic from a proxy.
func (t *Toxiproxy) RemoveToxic(ctx context.Context, proxy, name string) error {
	_, err := t.do(ctx, http.MethodDelete, "/proxies/"+proxy+"/toxics/"+name, nil)
	if err != nil {
		return fmt.Errorf("chaos: remove toxic %s from %s: %w", name, proxy, err)
	}
	return nil
}

// apiError is a non-2xx response from Toxiproxy.
type apiError struct {
	status int
	body   string
}

func (e *apiError) Error() string {
	return fmt.Sprintf("toxiproxy: status %d: %s", e.status, strings.TrimSpace(e.body))
}

func isNotFound(err error) bool {
	var apiErr *apiError
	return errors.As(err, &apiErr) && apiErr.status == http.StatusNotFound
}

func (t *Toxiproxy) do(ctx context.Context, method, path string, payload any) ([]byte, error) {
	var body *bytes.Reader
	if payload != nil {
		encoded, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("chaos: encode request: %w", err)
		}
		body = bytes.NewReader(encoded)
	} else {
		body = bytes.NewReader(nil)
	}
	req, err := http.NewRequestWithContext(ctx, method, t.baseURL+path, body)
	if err != nil {
		return nil, fmt.Errorf("chaos: build request: %w", err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := t.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("chaos: %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("chaos: read response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &apiError{status: resp.StatusCode, body: string(data)}
	}
	return data, nil
}
