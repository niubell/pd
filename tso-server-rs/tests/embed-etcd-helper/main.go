// Copyright 2026 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"go.etcd.io/etcd/server/v3/embed"
)

type readyMessage struct {
	Endpoint string `json:"endpoint"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "embed-etcd-helper failed: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	dir, err := os.MkdirTemp("", "tso-server-rs-etcd-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	cfg := embed.NewConfig()
	cfg.Name = fmt.Sprintf("tso-server-rs-%d", time.Now().UnixNano())
	cfg.Dir = filepath.Join(dir, "etcd")
	cfg.WalDir = ""
	cfg.Logger = "zap"
	cfg.LogOutputs = []string{"stderr"}
	cfg.StrictReconfigCheck = false

	peerURL, err := allocURL()
	if err != nil {
		return err
	}
	clientURL, err := allocURL()
	if err != nil {
		return err
	}
	cfg.ListenPeerUrls = []url.URL{*peerURL}
	cfg.AdvertisePeerUrls = cfg.ListenPeerUrls
	cfg.ListenClientUrls = []url.URL{*clientURL}
	cfg.AdvertiseClientUrls = cfg.ListenClientUrls
	cfg.InitialCluster = fmt.Sprintf("%s=%s", cfg.Name, cfg.ListenPeerUrls[0].String())
	cfg.ClusterState = embed.ClusterStateFlagNew

	etcd, err := embed.StartEtcd(cfg)
	if err != nil {
		return err
	}
	defer etcd.Close()

	select {
	case <-etcd.Server.ReadyNotify():
	case err := <-etcd.Err():
		return err
	}

	if err := json.NewEncoder(os.Stdout).Encode(readyMessage{
		Endpoint: cfg.ListenClientUrls[0].String(),
	}); err != nil {
		return err
	}

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	select {
	case <-sigCh:
	case err := <-etcd.Err():
		if err != nil {
			return err
		}
	}
	return nil
}

func allocURL() (*url.URL, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	defer listener.Close()
	return url.Parse("http://" + listener.Addr().String())
}
