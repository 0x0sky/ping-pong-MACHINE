// © 2026 aiaiaiai · aiaiaiai.org
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	pingpong "github.com/0x0sky/ping-pong-MACHINE"
)

func run() error {
	path := flag.String("config", "", "path to the node's JSON configuration")
	flag.Parse()
	if *path == "" || flag.NArg() > 0 {
		return fmt.Errorf("usage: ping-pong-machine -config node.json")
	}
	file, err := os.Open(*path)
	if err != nil {
		return err
	}
	defer file.Close()
	var config pingpong.Config
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&config); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("expected one JSON object in %s", *path)
	}
	agent, err := pingpong.New(config, os.Getenv("PING_PONG_TOKEN"))
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return agent.Run(ctx)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
