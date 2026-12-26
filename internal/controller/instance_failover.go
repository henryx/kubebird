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

package controller

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	kubebirdv1 "github.com/henryx/kubebird/api/v1"
)

// Failover (docs/design/replication-research.md, section 6; what's built
// is in docs/design/replication.md, "Failover"). Built so far: the
// primary's probes and failure detection. Nothing is promoted yet: that
// needs the old primary fenced first.
const (
	// defaultFailoverAfter is spec.replication.failover.after's default,
	// applied here too: an omitted failover section gets no CRD defaults.
	defaultFailoverAfter = 5 * time.Minute

	// The probes' windows (period times failure threshold) are what
	// fencing's T (readiness, 30s) and W (liveness, 60s) come from: the
	// liveness window must stay longer than the readiness one by at least
	// the time the server takes to stop.
	livenessInitialDelaySeconds      = 30
	livenessPeriodSeconds            = 10
	livenessFailureThreshold         = 6
	primaryReadinessPeriodSeconds    = 10
	primaryReadinessFailureThreshold = 3
)

// firebirdLivenessProbe restarts a member's server, primary or replica,
// once it no longer accepts connections.
func firebirdLivenessProbe() *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler:        corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(firebirdPort)}},
		InitialDelaySeconds: livenessInitialDelaySeconds,
		PeriodSeconds:       livenessPeriodSeconds,
		FailureThreshold:    livenessFailureThreshold,
	}
}

// primaryReadinessProbe keeps the primary's pod ready while its server
// accepts connections. A replica's waits for its seed instead.
func primaryReadinessProbe() *corev1.Probe {
	return &corev1.Probe{
		ProbeHandler:     corev1.ProbeHandler{TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(firebirdPort)}},
		PeriodSeconds:    primaryReadinessPeriodSeconds,
		FailureThreshold: primaryReadinessFailureThreshold,
	}
}

// failoverEnabled reports whether the primary's failure is watched for:
// with replicas, unless spec.replication.failover.enabled is false.
func failoverEnabled(instance *kubebirdv1.Instance) bool {
	enabled := instance.Spec.Replication.Failover.Enabled
	return replicationEnabled(instance) && (enabled == nil || *enabled)
}

// failoverAfter returns spec.replication.failover.after, or its default.
func failoverAfter(instance *kubebirdv1.Instance) time.Duration {
	if after := instance.Spec.Replication.Failover.After; after != nil {
		return after.Duration
	}
	return defaultFailoverAfter
}

// primaryHeld reports whether an operation recorded in status stops or
// restarts the primary on purpose: a seed, a rollout with sync replicas, a
// major upgrade, or a promotion. However long it lasts, the primary hasn't
// failed.
func primaryHeld(instance *kubebirdv1.Instance) bool {
	status := instance.Status.Replication
	return instance.Status.Upgrade != nil ||
		status != nil && (status.Seed != nil || status.Rollout != nil || status.Promotion != nil)
}

// trackPrimaryReadiness keeps status.replication.primaryNotReadySince in
// step with the primary's pod: set to now when it's first seen not ready
// (or missing), cleared once it's ready again, held on purpose, or has no
// streaming replica that could take over.
func (r *InstanceReconciler) trackPrimaryReadiness(ctx context.Context, instance *kubebirdv1.Instance, now time.Time) error {
	status := instance.Status.Replication
	if status == nil {
		return nil
	}
	down := false
	if failoverEnabled(instance) && !primaryHeld(instance) && streamingReplicas(status.Replicas) > 0 {
		pod, err := r.getPod(ctx, instance, firebirdPodName(instance))
		if err != nil {
			return err
		}
		down = !podReady(pod)
	}
	if down == (status.PrimaryNotReadySince != nil) {
		return nil
	}
	status.PrimaryNotReadySince = nil
	if down {
		status.PrimaryNotReadySince = &metav1.Time{Time: now}
	}
	if err := r.Status().Update(ctx, instance); err != nil {
		return fmt.Errorf("failed to record the primary's readiness: %w", err)
	}
	if down {
		logf.FromContext(ctx).Info("Primary pod is not ready", "pod", firebirdPodName(instance),
			"failoverAfter", failoverAfter(instance).String())
	}
	return nil
}

// primaryFailed reports whether the primary has been not ready for
// spec.replication.failover.after.
func primaryFailed(instance *kubebirdv1.Instance, now time.Time) bool {
	status := instance.Status.Replication
	return failoverEnabled(instance) && status != nil && status.PrimaryNotReadySince != nil &&
		now.Sub(status.PrimaryNotReadySince.Time) >= failoverAfter(instance)
}
