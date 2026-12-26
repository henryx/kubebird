/*
Copyright 2026 Enrico Bianchi.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Command fence is the fencing sidecar of an Instance's Firebird pods: it
// renews the primary's Lease and lets the server run only while it does
// (see internal/fence).
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	coordinationclient "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/henryx/kubebird/internal/fence"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	namespace := flag.String("namespace", "", "The Lease's namespace.")
	lease := flag.String("lease", "", "The name of the primary's Lease.")
	member := flag.String("member", "", "The member this pod runs, the holder identity it renews the Lease as.")
	permitFile := flag.String("permit", fence.PermitFile, "The permit file shared with the Firebird container.")
	flag.Parse()
	if *namespace == "" || *lease == "" || *member == "" {
		return fmt.Errorf("-namespace, -lease and -member are required")
	}

	config, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("failed to get the cluster configuration: %w", err)
	}
	client, err := coordinationclient.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("failed to create the Lease client: %w", err)
	}
	permit, err := fence.NewPermit(*permitFile)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	(&fence.Renewer{
		Leases: client.Leases(*namespace),
		Name:   *lease,
		Member: *member,
		Permit: permit,
		Log:    zap.New(),
	}).Run(ctx)
	return nil
}
