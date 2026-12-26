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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coordinationclient "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/utils/ptr"
)

// HeartbeatPeriod is how often a member's own Lease is renewed.
const HeartbeatPeriod = 10 * time.Second

// Heartbeat renews the Lease named after its member, whatever the member's
// role and whether its server runs, so the operator sees that the member's
// node reaches the API server: a fenced old primary, which never gets
// ready again, is back once its Lease is renewed. It grants nothing, and
// never creates the Lease.
type Heartbeat struct {
	Leases coordinationclient.LeaseInterface
	Member string
	Log    logr.Logger

	// failing is whether the last renewal failed, so only changes are
	// logged.
	failing bool
}

// Run renews the Lease every HeartbeatPeriod until ctx is done.
func (h *Heartbeat) Run(ctx context.Context) {
	ticker := time.NewTicker(HeartbeatPeriod)
	defer ticker.Stop()
	for {
		h.step(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (h *Heartbeat) step(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, RequestTimeout)
	defer cancel()
	err := h.renew(ctx)
	if apierrors.IsConflict(err) {
		err = h.renew(ctx)
	}
	switch {
	case err != nil && !h.failing && !errors.Is(ctx.Err(), context.Canceled):
		h.Log.Error(err, "Failed to renew the member's own Lease", "lease", h.Member)
	case err == nil && h.failing:
		h.Log.Info("Renewed the member's own Lease again", "lease", h.Member)
	}
	h.failing = err != nil
}

func (h *Heartbeat) renew(ctx context.Context) error {
	lease, err := h.Leases.Get(ctx, h.Member, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("failed to get the Lease: %w", err)
	}
	lease.Spec.RenewTime = ptr.To(metav1.NowMicro())
	lease.Spec.LeaseDurationSeconds = ptr.To(int32(LeaseDuration / time.Second))
	if _, err := h.Leases.Update(ctx, lease, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("failed to update the Lease: %w", err)
	}
	return nil
}
