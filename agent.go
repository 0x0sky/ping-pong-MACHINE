// © 2026 aiaiaiai · aiaiaiai.org
// SPDX-License-Identifier: MIT

// Package pingpong provides a heartbeat registry and peer failover for workers and services.
package pingpong

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Config describes a primary when Main is nil and a child otherwise.
// Members is the authoritative membership on the primary and an optional seed on children.
type Config struct {
	Name      string             `json:"name"`
	Bind      Address            `json:"bind"`
	Address   *Address           `json:"address,omitempty"`
	Main      *Address           `json:"main,omitempty"`
	Members   map[string]Address `json:"members,omitempty"`
	StatePath string             `json:"state_path,omitempty"`

	Interval      time.Duration `json:"-"`
	RetryInterval time.Duration `json:"-"`
	Timeout       time.Duration `json:"-"`
	Logger        *slog.Logger  `json:"-"`
}

// Status describes what the local agent could reach on its last check.
type Status struct {
	Name     string `json:"name"`
	Mode     string `json:"mode"`
	NextPeer string `json:"next_peer,omitempty"`
}

type Agent struct {
	config  Config
	address Address
	auth    []byte
	client  *http.Client
	running atomic.Bool

	mu     sync.RWMutex
	nodes  []Node
	status Status
}

// New creates an agent. Run starts its listener and, on children, the heartbeat loop.
func New(config Config, token string) (*Agent, error) {
	if !nodeName.MatchString(config.Name) {
		return nil, errors.New("invalid node name")
	}
	if len(token) == 0 || len(token) > 256 || strings.IndexFunc(token, func(r rune) bool {
		return r < '!' || r > '~'
	}) >= 0 {
		return nil, errors.New("token must contain 1–256 printable ASCII characters without spaces")
	}
	bind, err := config.Bind.normalized(true)
	if err != nil {
		return nil, err
	}
	config.Bind = bind
	if config.Interval == 0 {
		config.Interval = 2 * time.Second
	}
	if config.RetryInterval == 0 {
		config.RetryInterval = 10 * time.Second
	}
	if config.Timeout == 0 {
		config.Timeout = 500 * time.Millisecond
	}
	if config.Timeout <= 0 || config.Timeout > config.Interval || config.Interval > config.RetryInterval {
		return nil, errors.New("expected 0 < timeout <= interval <= retry interval")
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}

	agent := &Agent{
		config: config, auth: []byte("Bearer " + token),
		client: &http.Client{
			Timeout:       config.Timeout,
			Transport:     &http.Transport{IdleConnTimeout: 30 * time.Second},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		status: Status{Name: config.Name, Mode: "stopped"},
	}
	if config.Main != nil {
		main, err := config.Main.normalized(false)
		if err != nil {
			return nil, fmt.Errorf("main endpoint: %w", err)
		}
		address := bind
		if config.Address != nil {
			address = *config.Address
		}
		agent.address, err = address.normalized(false)
		if err != nil || agent.address.socket() == main.socket() {
			return nil, errors.New("child requires an advertised address distinct from main")
		}
		agent.config.Main = &main
	}
	if err := agent.loadMembership(config.Members); err != nil {
		return nil, err
	}
	return agent, nil
}

func (a *Agent) loadMembership(members map[string]Address) error {
	entries := make([]Node, 0, len(members))
	for name, address := range members {
		entries = append(entries, Node{Name: name, Address: address})
	}
	entries, err := validateRoster(entries)
	if err != nil {
		return err
	}
	cached := a.readCache()
	if a.config.Main != nil {
		if len(entries) > 0 && !slices.ContainsFunc(entries, a.isSelf) {
			return errors.New("members must include this child's name and advertised address")
		}
		if slices.ContainsFunc(cached, a.isSelf) {
			entries = cached
		}
	} else {
		for i := range entries {
			if entries[i].Name == a.config.Name {
				return errors.New("primary name must be distinct from its children")
			}
			for _, previous := range cached {
				if previous.Name == entries[i].Name && previous.Address == entries[i].Address {
					entries[i].UpdateAt = previous.UpdateAt
					break
				}
			}
		}
	}
	a.nodes = entries
	return nil
}

func (a *Agent) readCache() []Node {
	if a.config.StatePath == "" {
		return nil
	}
	file, err := os.Open(a.config.StatePath)
	if err == nil {
		defer file.Close()
		var nodes []Node
		nodes, err = parseRoster(file)
		if err == nil {
			return nodes
		}
	}
	if !errors.Is(err, os.ErrNotExist) {
		a.config.Logger.Warn("could not load node roster", "node", a.config.Name, "error", err)
	}
	return nil
}

// Run serves heartbeat endpoints until the context is canceled or the listener fails.
func (a *Agent) Run(ctx context.Context) error {
	if !a.running.CompareAndSwap(false, true) {
		return errors.New("agent already running")
	}
	defer a.running.Store(false)
	if ctx.Err() != nil {
		return nil
	}
	listener, err := net.Listen("tcp", a.config.Bind.socket())
	if err != nil {
		return err
	}
	defer listener.Close()
	defer a.setMode("stopped", "")
	defer a.client.CloseIdleConnections()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	monitorDone := make(chan struct{})
	if a.config.Main == nil {
		a.setMode("primary", "")
		close(monitorDone)
	} else {
		a.setMode("starting", "")
		go func() {
			defer close(monitorDone)
			a.monitor(ctx)
		}()
	}
	server := &http.Server{
		Handler: http.HandlerFunc(a.serveHTTP), ReadHeaderTimeout: time.Second,
		ReadTimeout: time.Second, WriteTimeout: 2 * time.Second, IdleTimeout: 5 * time.Second,
	}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	select {
	case <-ctx.Done():
	case err = <-serveDone:
	}
	cancel()
	shutdownCtx, stopShutdown := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopShutdown()
	if shutdownErr := server.Shutdown(shutdownCtx); shutdownErr != nil {
		_ = server.Close()
		err = errors.Join(err, shutdownErr)
	}
	<-monitorDone
	return err
}

// Status returns a copy of the latest local mode and next reachable peer.
func (a *Agent) Status() Status {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.status
}

// Nodes returns a copy of the latest primary roster or the configured seed.
func (a *Agent) Nodes() []Node {
	a.mu.RLock()
	defer a.mu.RUnlock()
	nodes := slices.Clone(a.nodes)
	for i := range nodes {
		if nodes[i].UpdateAt != nil {
			stamp := *nodes[i].UpdateAt
			nodes[i].UpdateAt = &stamp
		}
	}
	return nodes
}

func (a *Agent) setMode(mode, peer string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.status.Mode, a.status.NextPeer = mode, peer
}

func (a *Agent) isSelf(node Node) bool {
	return node.Name == a.config.Name && node.Address == a.address
}

func (a *Agent) replaceRoster(nodes []Node) {
	a.nodes = nodes
	if a.config.StatePath != "" {
		if err := saveRoster(a.config.StatePath, nodes); err != nil {
			a.config.Logger.Warn("could not save node roster", "node", a.config.Name, "error", err)
		}
	}
}

func (a *Agent) heartbeat(name string, received time.Time) ([]Node, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	index := slices.IndexFunc(a.nodes, func(node Node) bool { return node.Name == name })
	if index < 0 {
		return nil, false
	}
	nodes := slices.Clone(a.nodes)
	if previous := nodes[index].UpdateAt; previous != nil && !received.After(*previous) {
		return nodes, true
	}
	nodes[index].UpdateAt = &received
	a.replaceRoster(nodes)
	return nodes, true
}

func (a *Agent) serveHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	write := func(code int, value any) {
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(value)
	}
	if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), a.auth) != 1 {
		write(http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/health":
		write(http.StatusOK, map[string]string{"name": a.config.Name})
	case r.Method == http.MethodGet && r.URL.Path == "/status":
		write(http.StatusOK, a.Status())
	case r.Method == http.MethodGet && r.URL.Path == "/nodes":
		write(http.StatusOK, a.Nodes())
	case r.Method == http.MethodPost && a.config.Main == nil && strings.HasPrefix(r.URL.Path, "/heartbeat/"):
		nodes, found := a.heartbeat(strings.TrimPrefix(r.URL.Path, "/heartbeat/"), time.Now().UTC())
		if !found {
			write(http.StatusForbidden, map[string]string{"error": "unknown node"})
			return
		}
		write(http.StatusOK, nodes)
	default:
		write(http.StatusNotFound, map[string]string{"error": "not found"})
	}
}

func (a *Agent) request(ctx context.Context, address Address, method, path string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://"+address.socket()+path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", string(a.auth))
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("heartbeat endpoint returned %d", resp.StatusCode)
	}
	return resp, nil
}

func (a *Agent) syncMain(ctx context.Context) bool {
	resp, err := a.request(ctx, *a.config.Main, http.MethodPost, "/heartbeat/"+a.config.Name)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	nodes, err := parseRoster(resp.Body)
	if err != nil || !slices.ContainsFunc(nodes, a.isSelf) {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.replaceRoster(nodes)
	return true
}

func (a *Agent) nextReachablePeer(ctx context.Context) string {
	nodes := a.Nodes()
	own := slices.IndexFunc(nodes, a.isSelf)
	if own < 0 {
		return ""
	}
	for offset := 1; offset < len(nodes) && ctx.Err() == nil; offset++ {
		candidate := nodes[(own+offset)%len(nodes)]
		resp, err := a.request(ctx, candidate.Address, http.MethodGet, "/health")
		if err != nil {
			continue
		}
		var identity struct{ Name string }
		err = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&identity)
		_ = resp.Body.Close()
		if err == nil && identity.Name == candidate.Name {
			return candidate.Name
		}
	}
	return ""
}

func (a *Agent) monitor(ctx context.Context) {
	var nextMainCheck time.Time
	connected := false
	for ctx.Err() == nil {
		if !time.Now().Before(nextMainCheck) {
			connected = a.syncMain(ctx)
			delay := a.config.RetryInterval
			if connected {
				delay = a.config.Interval
			}
			nextMainCheck = time.Now().Add(delay)
		}
		if connected {
			a.setMode("main_connected", "")
		} else if peer := a.nextReachablePeer(ctx); peer != "" {
			a.setMode("peer", peer)
		} else {
			a.setMode("isolated", "")
		}
		timer := time.NewTimer(min(a.config.Interval, time.Until(nextMainCheck)))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
