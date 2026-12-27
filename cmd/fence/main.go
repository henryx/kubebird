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

// Command fence is the fencing sidecar of an Instance's Firebird pods (see
// internal/fence). On the primary (-lease), it renews the Lease and lets
// the server run only while it does, or while every replica confirms
// (-failsafe). On a replica (-listen), it confirms. On either, it renews
// the member's own Lease, named after it.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-logr/logr"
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

type options struct {
	namespace, lease, member, permit, failsafe, listen, proxy string

	log logr.Logger
}

func run() error {
	var o options
	flag.StringVar(&o.member, "member", "", "The member this pod runs, the holder identity it renews the Lease as.")
	flag.StringVar(&o.namespace, "namespace", "", "The Leases' namespace.")
	flag.StringVar(&o.lease, "lease", "", "The name of the primary's Lease, on the primary.")
	flag.StringVar(&o.permit, "permit", fence.PermitFile, "The permit file shared with the Firebird container.")
	flag.StringVar(&o.failsafe, "failsafe", "", "The directory holding the failsafe's key and replicas.")
	flag.StringVar(&o.listen, "listen", "", "The address to confirm on, on a replica.")
	flag.StringVar(&o.proxy, "proxy", "", "The replicas' address to proxy replication to, %d being the member's number.")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	o.log = zap.New()
	if o.proxy != "" {
		proxy := &fence.Proxy{Target: o.proxy, Log: o.log}
		if o.lease == "" && o.listen == "" {
			// A primary without fencing.
			return proxy.Run(ctx)
		}
		go func() {
			if err := proxy.Run(ctx); err != nil {
				o.log.Error(err, "Failed to proxy replication")
			}
		}()
	}
	switch {
	case o.member == "" || o.namespace == "" || (o.lease == "") == (o.listen == ""):
		return errors.New("-member, -namespace and either -lease or -listen are required")
	case o.listen != "" && o.failsafe == "":
		return errors.New("-listen needs -failsafe")
	}
	config, err := rest.InClusterConfig()
	if err != nil {
		return fmt.Errorf("failed to get the cluster configuration: %w", err)
	}
	client, err := coordinationclient.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("failed to create the Lease client: %w", err)
	}
	leases := client.Leases(o.namespace)
	// On its own, so a slow renewal never delays the primary's Lease.
	go (&fence.Heartbeat{Leases: leases, Member: o.member, Log: o.log}).Run(ctx)
	if o.listen != "" {
		return confirm(ctx, o)
	}
	return renew(ctx, o, leases)
}

// renew runs the primary's side until ctx is done.
func renew(ctx context.Context, o options, leases coordinationclient.LeaseInterface) error {
	permit, err := fence.NewPermit(o.permit)
	if err != nil {
		return err
	}
	renewer := &fence.Renewer{
		Leases: leases,
		Name:   o.lease,
		Member: o.member,
		Permit: permit,
		Log:    o.log,
	}
	if o.failsafe != "" {
		confirmer, err := fence.NewConfirmer(o.failsafe, o.member)
		if err != nil {
			return err
		}
		renewer.Failsafe = confirmer.Confirm
	}
	renewer.Run(ctx)
	return nil
}

// confirm runs a replica's side until ctx is done.
func confirm(ctx context.Context, o options) error {
	answerer, err := fence.NewAnswerer(o.failsafe, o.member, os.Getenv("POD_UID"), o.log)
	if err != nil {
		return err
	}
	server := &http.Server{
		Addr:              o.listen,
		Handler:           answerer.Handler(),
		ReadHeaderTimeout: fence.ConfirmTimeout,
		ReadTimeout:       fence.ConfirmTimeout,
		WriteTimeout:      fence.ConfirmTimeout,
		MaxHeaderBytes:    1 << 13,
	}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("failed to serve confirmations: %w", err)
	}
	return nil
}
