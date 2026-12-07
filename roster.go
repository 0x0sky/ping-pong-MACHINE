// © 2026 aiaiaiai · aiaiaiai.org
// SPDX-License-Identifier: MIT

package pingpong

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	defaultPort    = 8100
	maxRosterBytes = 1 << 20
)

var (
	nodeName = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	dnsName  = regexp.MustCompile(`^[a-z0-9]+([.-][a-z0-9]+)*$`)
)

// Address identifies a listening endpoint by IPv4 address or a private DNS name.
type Address struct {
	IP   string `json:"ip,omitempty"`
	Host string `json:"host,omitempty"`
	Port uint16 `json:"port,omitempty"`
}

func (a Address) normalized(bind bool) (Address, error) {
	if a.Port == 0 {
		a.Port = defaultPort
	}
	if a.IP != "" && a.Host == "" {
		ip, err := netip.ParseAddr(a.IP)
		if err == nil && ip.Is4() && (bind || !ip.IsUnspecified()) {
			a.IP = ip.String()
			return a, nil
		}
	}
	a.Host = strings.ToLower(a.Host)
	if !bind && a.IP == "" && len(a.Host) <= 253 && dnsName.MatchString(a.Host) {
		return a, nil
	}
	return Address{}, fmt.Errorf("invalid address %+v", a)
}

func (a Address) socket() string {
	host := a.IP
	if a.Host != "" {
		host = a.Host
	}
	return net.JoinHostPort(host, strconv.Itoa(int(a.Port)))
}

// Node is one record in the primary's roster. UpdateAt is null until the primary receives a heartbeat.
type Node struct {
	Name     string     `json:"name"`
	Address  Address    `json:"address"`
	UpdateAt *time.Time `json:"update_at"`
}

func parseRoster(reader io.Reader) ([]Node, error) {
	data, err := io.ReadAll(io.LimitReader(reader, maxRosterBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxRosterBytes {
		return nil, errors.New("roster exceeds size limit")
	}
	var nodes []Node
	if err := json.Unmarshal(data, &nodes); err != nil {
		return nil, err
	}
	return validateRoster(nodes)
}

func validateRoster(nodes []Node) ([]Node, error) {
	if nodes == nil {
		return nil, errors.New("expected a node list")
	}
	names := make(map[string]bool, len(nodes))
	addresses := make(map[string]bool, len(nodes))
	for i := range nodes {
		node := &nodes[i]
		address, err := node.Address.normalized(false)
		if err != nil || !nodeName.MatchString(node.Name) || names[node.Name] || addresses[address.socket()] {
			return nil, fmt.Errorf("invalid or duplicate member %q", node.Name)
		}
		node.Address = address
		names[node.Name], addresses[address.socket()] = true, true
		if node.UpdateAt != nil {
			utc := node.UpdateAt.UTC()
			node.UpdateAt = &utc
		}
	}
	slices.SortFunc(nodes, func(a, b Node) int { return strings.Compare(a.Name, b.Name) })
	return nodes, nil
}

func saveRoster(path string, nodes []Node) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	file, err := os.CreateTemp(dir, ".ping-pong-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	writeErr := json.NewEncoder(file).Encode(nodes)
	closeErr := file.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}
