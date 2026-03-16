// Copyright 2017 TiKV Project Authors.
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

package command

import (
	"strconv"

	"github.com/spf13/cobra"

	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/pkg/caller"
	"github.com/tikv/pd/pkg/utils/tsoutil"
)

// NewTSOCommand return a TSO subcommand of rootCmd
func NewTSOCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "tso <timestamp>",
		Short: "parse TSO to the system and logic time",
		Run:   showTSOCommandFunc,
	}
	cmd.AddCommand(newTSOCurrentCommand())
	return cmd
}

func showTSOCommandFunc(cmd *cobra.Command, args []string) {
	if len(args) != 1 {
		cmd.Println("Usage: tso <timestamp>")
		return
	}
	ts, err := strconv.ParseUint(args[0], 10, 64)
	if err != nil {
		cmd.Printf("Failed to parse TSO: %s\n", err)
		return
	}

	physicalTime, logical := tsoutil.ParseTS(ts)
	cmd.Println("system: ", physicalTime)
	cmd.Println("logic:  ", logical)
}

func newTSOCurrentCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "current",
		Short: "get current TSO timestamp",
		Run:   showTSOCurrentCommandFunc,
	}
}

func showTSOCurrentCommandFunc(cmd *cobra.Command, args []string) {
	if len(args) != 0 {
		cmd.Println("Usage: tso current")
		return
	}

	caPath, err := cmd.Flags().GetString("cacert")
	if err != nil {
		cmd.Printf("Failed to get TLS CA path: %s\n", err)
		return
	}
	certPath, err := cmd.Flags().GetString("cert")
	if err != nil {
		cmd.Printf("Failed to get TLS cert path: %s\n", err)
		return
	}
	keyPath, err := cmd.Flags().GetString("key")
	if err != nil {
		cmd.Printf("Failed to get TLS key path: %s\n", err)
		return
	}

	rawEndpoints := getEndpoints(cmd)
	endpoints := make([]string, 0, len(rawEndpoints))
	for _, endpoint := range rawEndpoints {
		checked, err := checkURL(endpoint)
		if err != nil {
			cmd.Printf("%s\n", err)
			return
		}
		endpoints = append(endpoints, checked)
	}

	pdCli, err := pd.NewClientWithContext(
		cmd.Context(),
		caller.Component(PDControlCallerID),
		endpoints,
		pd.SecurityOption{
			CAPath:   caPath,
			CertPath: certPath,
			KeyPath:  keyPath,
		},
	)
	if err != nil {
		cmd.Printf("Failed to create PD client: %s\n", err)
		return
	}
	defer pdCli.Close()

	physical, logical, err := pdCli.GetTS(cmd.Context())
	if err != nil {
		cmd.Printf("Failed to get current TSO: %s\n", err)
		return
	}

	cmd.Println(tsoutil.ComposeTS(physical, logical))
}
