// © 2026 aiaiaiai · aiaiaiai.org
// SPDX-License-Identifier: MIT

package pingpong

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"
)

const testToken = "local-test-token"

func TestFailoverAndRecovery(t *testing.T) {
	addresses := reserveAddresses(t, 4)
	main, first, second, third := addresses[0], addresses[1], addresses[2], addresses[3]
	members := map[string]Address{"a": first, "b": second, "c": third}
	dir := t.TempDir()
	config := func(name string, bind Address, main *Address, members map[string]Address) Config {
		return Config{
			Name: name, Bind: bind, Main: main, Members: members,
			StatePath: filepath.Join(dir, name+".json"),
			Interval:  120 * time.Millisecond, Timeout: 100 * time.Millisecond, RetryInterval: 250 * time.Millisecond,
		}
	}

	a, stopA := runAgent(t, config("a", first, &main, members))
	b, stopB := runAgent(t, config("b", second, &main, members))
	c, stopC := runAgent(t, config("c", third, &main, members))
	waitMode(t, a, "peer", "b")
	waitMode(t, b, "peer", "c")
	waitMode(t, c, "peer", "a")

	primary, stopMain := runAgent(t, config("main", main, nil, members))
	for _, child := range []*Agent{a, b, c} {
		waitMode(t, child, "main_connected", "")
	}
	stopB()
	stopMain()
	previousB := primary.Nodes()[1].UpdateAt
	if previousB == nil || previousB.Location() != time.UTC {
		t.Fatal("expected the primary to record the last heartbeat in UTC")
	}
	waitMode(t, a, "peer", "c")
	waitMode(t, c, "peer", "a")

	stopA()
	a, _ = runAgent(t, config("a", first, &main, nil))
	waitMode(t, a, "peer", "c")
	if snapshot := a.Nodes(); len(snapshot) != 3 || snapshot[0].UpdateAt == nil {
		t.Fatalf("child did not load the roster from disk: %+v", snapshot)
	}
	stopC()
	waitMode(t, a, "isolated", "")

	primary, _ = runAgent(t, config("main", main, nil, members))
	waitMode(t, a, "main_connected", "")
	if last := primary.Nodes()[1].UpdateAt; last == nil || !last.Equal(*previousB) {
		t.Fatalf("primary didn't restore the offline child's last heartbeat: %v", last)
	}
}

func TestHeartbeatAuthenticationAndMembership(t *testing.T) {
	addresses := reserveAddresses(t, 2)
	primary, _ := runAgent(t, Config{
		Name: "main", Bind: addresses[0], Members: map[string]Address{"a": addresses[1]},
	})
	waitMode(t, primary, "primary", "")

	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()
	for _, check := range []struct {
		name  string
		token string
		code  int
	}{
		{"a", "", http.StatusUnauthorized},
		{"unknown", testToken, http.StatusForbidden},
		{"a", testToken, http.StatusOK},
	} {
		endpoint := fmt.Sprintf("http://%s/heartbeat/%s", addresses[0].socket(), check.name)
		req, err := http.NewRequest(http.MethodPost, endpoint, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+check.token)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, err = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != check.code {
			t.Fatalf("heartbeat from %s = %d, want %d", check.name, resp.StatusCode, check.code)
		}
	}
}

func reserveAddresses(t *testing.T, count int) []Address {
	t.Helper()
	addresses := make([]Address, 0, count)
	for range count {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		addresses = append(addresses, Address{IP: "127.0.0.1", Port: uint16(listener.Addr().(*net.TCPAddr).Port)})
	}
	return addresses
}

func runAgent(t *testing.T, config Config) (*Agent, func()) {
	t.Helper()
	agent, err := New(config, testToken)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		err = agent.Run(ctx)
	}()
	stop := func() {
		cancel()
		select {
		case <-done:
			if err != nil {
				t.Errorf("run %s: %v", config.Name, err)
			}
		case <-time.After(3 * time.Second):
			t.Errorf("agent %s did not stop", config.Name)
		}
	}
	t.Cleanup(stop)
	return agent, stop
}

func waitMode(t *testing.T, agent *Agent, mode, peer string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if status := agent.Status(); status.Mode == mode && status.NextPeer == peer {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("got %+v, want mode %s and peer %q", agent.Status(), mode, peer)
}
