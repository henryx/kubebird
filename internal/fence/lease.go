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

package fence

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coordinationclient "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/utils/ptr"
)

const (
	// LeaseDuration is fencing's T: how long the server may run after the
	// last successful renewal was sent. It equals the primary's readiness
	// window (3 x 10s).
	LeaseDuration = 30 * time.Second
	// RenewPeriod is how often the Lease is renewed.
	RenewPeriod = 5 * time.Second
	// RequestTimeout bounds each renewal: a node cut off from the API
	// server times out rather than failing.
	RequestTimeout = 4 * time.Second
)

// errNotHolder is a renewal refused because the Lease is another member's,
// or doesn't exist.
var errNotHolder = errors.New("the Lease isn't held by this member")

// Renewer renews an Instance's primary Lease as one of its members, and
// grants the server's permit from each renewal. It never creates the
// Lease nor takes it: only the operator says who holds it.
type Renewer struct {
	Leases coordinationclient.LeaseInterface
	// Name is the Lease's, and Member the holder identity renewed as.
	Name   string
	Member string
	Permit *Permit
	Log    logr.Logger
	// Failsafe, if any, is asked when the Lease can't be renewed; no
	// error keeps the server running.
	Failsafe func(context.Context) error

	// uptime is Uptime, replaced by tests.
	uptime func() (time.Duration, error)
	// lease is the Lease as last read or written, so a renewal is a
	// single update: one made on an outdated copy conflicts.
	lease *coordinationv1.Lease
	// state is the last one logged.
	state string
}

// Run renews the Lease every RenewPeriod until ctx is done. The permit is
// left as it is then: it expires by itself.
func (r *Renewer) Run(ctx context.Context) {
	ticker := time.NewTicker(RenewPeriod)
	defer ticker.Stop()
	for {
		r.step(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// step renews the Lease once: the permit is extended on success, revoked
// when another member holds the Lease. On any other failure the failsafe
// extends it instead; without one, or its confirmation, it's left to
// expire.
func (r *Renewer) step(ctx context.Context) {
	sent, err := r.renew(ctx)
	switch {
	case err == nil:
		if err := r.Permit.Grant(sent + LeaseDuration); err != nil {
			r.Log.Error(err, "Failed to grant the server's permit")
			return
		}
		r.report("Renewed the Lease, the server may run")
	case errors.Is(err, errNotHolder):
		if err := r.Permit.Revoke(); err != nil {
			r.Log.Error(err, "Failed to revoke the server's permit")
			return
		}
		r.report("Fenced the server: the Lease isn't held by this member")
	default:
		r.confirm(ctx, err)
	}
}

// confirm extends the permit through the failsafe, after renewErr. It's
// counted from before the replicas were asked, and so from before any of
// them confirmed: their refusal to be promoted always outlasts it.
func (r *Renewer) confirm(ctx context.Context, renewErr error) {
	failure := "the Lease can't be renewed"
	if r.Failsafe != nil {
		asked, err := r.now()
		if err == nil {
			err = r.Failsafe(ctx)
		}
		if err == nil {
			if err := r.Permit.Grant(asked + LeaseDuration); err != nil {
				r.Log.Error(err, "Failed to grant the server's permit")
				return
			}
			r.report("Kept the server running: the Lease can't be renewed, but every replica confirmed")
			return
		}
		renewErr = errors.Join(renewErr, err)
		failure += " and not every replica confirmed"
	}
	r.state = ""
	r.Log.Error(renewErr, "Left the server's permit to expire: "+failure)
}

// now returns the node's uptime.
func (r *Renewer) now() (time.Duration, error) {
	if r.uptime != nil {
		return r.uptime()
	}
	return Uptime()
}

// report logs message when it's a change.
func (r *Renewer) report(message string) {
	if r.state != message {
		r.state = message
		r.Log.Info(message, "lease", r.Name, "member", r.Member)
	}
}

// renew updates the Lease's renewTime, returning the node's uptime from
// just before the update was sent: the operator can't have seen the
// renewal earlier, so what it waits always outlasts the permit.
func (r *Renewer) renew(ctx context.Context) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, RequestTimeout)
	defer cancel()
	sent, err := r.update(ctx)
	if apierrors.IsConflict(err) {
		// Changed since it was last read, e.g. by the operator moving
		// it to another member: read it again at once.
		sent, err = r.update(ctx)
	}
	return sent, err
}

func (r *Renewer) update(ctx context.Context) (time.Duration, error) {
	if r.lease == nil {
		lease, err := r.Leases.Get(ctx, r.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return 0, errNotHolder
		}
		if err != nil {
			return 0, fmt.Errorf("failed to get the Lease: %w", err)
		}
		r.lease = lease
	}
	lease := r.lease.DeepCopy()
	r.lease = nil
	if ptr.Deref(lease.Spec.HolderIdentity, "") != r.Member {
		return 0, errNotHolder
	}
	lease.Spec.RenewTime = ptr.To(metav1.NowMicro())
	lease.Spec.LeaseDurationSeconds = ptr.To(int32(LeaseDuration / time.Second))
	sent, err := r.now()
	if err != nil {
		return 0, err
	}
	updated, err := r.Leases.Update(ctx, lease, metav1.UpdateOptions{})
	if apierrors.IsNotFound(err) {
		return 0, errNotHolder
	}
	if err != nil {
		return 0, fmt.Errorf("failed to update the Lease: %w", err)
	}
	r.lease = updated
	return sent, nil
}
