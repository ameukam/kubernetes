/*
Copyright The Kubernetes Authors.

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

package microvm

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"

	"google.golang.org/grpc/status"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilvalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	drvapi "k8s.io/kubelet/pkg/apis/microvm/v1alpha1"
	apivalidation "k8s.io/kubernetes/pkg/apis/core/validation"
	"k8s.io/kubernetes/pkg/kubelet/metrics"
)

const (
	// Limits of metav1.Condition, which driver-supplied values must fit.
	maxConditionReasonLength  = 1024
	maxConditionMessageLength = 32 * 1024
)

// conditionReasonPattern is the reason format metav1.Condition accepts.
var conditionReasonPattern = regexp.MustCompile(`^[A-Za-z]([A-Za-z0-9_,:]*[A-Za-z0-9_])?$`)

// writeStatus patches status when it differs from what is stored, so a MicroVM
// normally costs one status write to start. A status that someone else changed,
// for example a controller marking the MicroVM not ready, is written again.
func (m *Manager) writeStatus(ctx context.Context, vm *computev1alpha1.MicroVM, want computev1alpha1.MicroVMStatus) error {
	m.mu.Lock()
	last, wrote := m.written[vm.UID]
	m.mu.Unlock()
	if wrote && vm.ResourceVersion == last.basedOn {
		// The cache does not show the last write yet: compare with that write, and
		// keep its transition times so an unchanged condition does not cause a rewrite.
		for i := range want.Conditions {
			want.Conditions[i].LastTransitionTime = transitionTime(last.status.Conditions, want.Conditions[i])
		}
		if equality.Semantic.DeepEqual(last.status, want) {
			return nil
		}
	} else if equality.Semantic.DeepEqual(vm.Status, want) {
		return nil
	}
	var phase any
	if want.Phase != "" {
		phase = want.Phase
	}
	patch, err := json.Marshal(map[string]any{
		// The UID makes the patch fail instead of landing on a new object with the
		// same name.
		"metadata": map[string]any{"uid": vm.UID},
		// Empty fields are sent as null, so that the patch clears them: a Failed
		// MicroVM must not keep the addresses of its guest.
		"status": map[string]any{
			"phase":              phase,
			"conditions":         want.Conditions,
			"observedGeneration": want.ObservedGeneration,
			"addresses":          want.Addresses,
		},
	})
	if err != nil {
		return err
	}
	_, err = m.cfg.Client.ComputeV1alpha1().MicroVMs(vm.Namespace).Patch(ctx, vm.Name, types.MergePatchType, patch, metav1.PatchOptions{}, "status")
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return nil // the object is gone or was replaced
	}
	if err != nil {
		return fmt.Errorf("patch status %s/%s: %w", vm.Namespace, vm.Name, err)
	}
	m.mu.Lock()
	m.written[vm.UID] = writtenStatus{basedOn: vm.ResourceVersion, status: want}
	seen, starting := m.firstSeen[vm.UID]
	if want.Phase != "" {
		delete(m.firstSeen, vm.UID)
	}
	m.mu.Unlock()
	if starting && want.Phase == computev1alpha1.MicroVMRunning {
		metrics.MicroVMStartDuration.Observe(time.Since(seen).Seconds())
	}
	if want.Phase == computev1alpha1.MicroVMFailed && vm.Status.Phase != computev1alpha1.MicroVMFailed && len(want.Conditions) > 0 {
		msg := want.Conditions[0].Message
		if msg == "" {
			msg = "The MicroVM failed."
		}
		m.event(vm, v1.EventTypeWarning, want.Conditions[0].Reason, msg)
	}
	return nil
}

// event records an event on a MicroVM. The reference is built here because the
// kubelet's scheme does not know the compute.k8s.io types.
func (m *Manager) event(vm *computev1alpha1.MicroVM, eventType, reason, msg string) {
	if m.cfg.Recorder == nil || !m.events.Allow() {
		return
	}
	if len(msg) > maxEventMessageLength {
		msg = strings.ToValidUTF8(msg[:maxEventMessageLength], "")
	}
	m.cfg.Recorder.Event(&v1.ObjectReference{
		APIVersion: computev1alpha1.SchemeGroupVersion.String(),
		Kind:       "MicroVM",
		Namespace:  vm.Namespace,
		Name:       vm.Name,
		UID:        vm.UID,
	}, eventType, reason, msg)
}

// observeDriverCall records the duration and result of a call to the driver.
func observeDriverCall(method string, start time.Time, err error) {
	metrics.MicroVMDriverOperationsDuration.WithLabelValues(method, status.Code(err).String()).Observe(time.Since(start).Seconds())
}

// statusFor maps the driver's view of a guest to MicroVM status. A guest that is
// only CREATED keeps the stored status, so starting costs no extra write.
func statusFor(vm *computev1alpha1.MicroVM, st *drvapi.VMStatus) computev1alpha1.MicroVMStatus {
	switch st.GetState() {
	case drvapi.VMState_RUNNING:
		out := computev1alpha1.MicroVMStatus{
			Phase:              computev1alpha1.MicroVMRunning,
			ObservedGeneration: &vm.Generation,
		}
		out.Addresses = guestAddresses(st.GetAddresses())
		cond := metav1.Condition{
			Type:               computev1alpha1.MicroVMConditionReady,
			Status:             metav1.ConditionFalse,
			Reason:             "GuestNotReady",
			ObservedGeneration: vm.Generation,
		}
		if st.GetReady() {
			cond.Status, cond.Reason = metav1.ConditionTrue, "GuestReady"
		}
		cond.LastTransitionTime = transitionTime(vm.Status.Conditions, cond)
		out.Conditions = []metav1.Condition{cond}
		return out
	case drvapi.VMState_STOPPED, drvapi.VMState_FAILED:
		fallback := "GuestFailed"
		if st.GetState() == drvapi.VMState_STOPPED {
			fallback = "GuestStopped"
		}
		reason, msg := st.GetReason(), st.GetMessage()
		if reason != "" && (len(reason) > maxConditionReasonLength || !conditionReasonPattern.MatchString(reason)) {
			msg = fmt.Sprintf("driver reason %q: %s", reason, msg)
			reason = ""
		}
		if reason == "" {
			reason = fallback
		}
		return failedStatus(vm, reason, msg)
	default:
		return vm.Status
	}
}

func failedStatus(vm *computev1alpha1.MicroVM, reason, msg string) computev1alpha1.MicroVMStatus {
	if len(msg) > maxConditionMessageLength {
		msg = msg[:maxConditionMessageLength]
	}
	cond := metav1.Condition{
		Type:               computev1alpha1.MicroVMConditionReady,
		Status:             metav1.ConditionFalse,
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: vm.Generation,
	}
	cond.LastTransitionTime = transitionTime(vm.Status.Conditions, cond)
	return computev1alpha1.MicroVMStatus{
		Phase:              computev1alpha1.MicroVMFailed,
		ObservedGeneration: &vm.Generation,
		Conditions:         []metav1.Condition{cond},
	}
}

// guestAddresses keeps the driver's addresses that MicroVM status accepts, at most
// one per IP family, so that one bad address does not get every status write refused.
func guestAddresses(ips []string) []computev1alpha1.MicroVMAddress {
	var out []computev1alpha1.MicroVMAddress
	families := map[bool]bool{}
	for _, ip := range ips {
		path := field.NewPath("ip")
		if len(utilvalidation.IsValidIP(path, ip)) > 0 || len(apivalidation.ValidateEndpointIP(ip, path)) > 0 {
			continue
		}
		v4 := !strings.Contains(ip, ":")
		if families[v4] {
			continue
		}
		families[v4] = true
		out = append(out, computev1alpha1.MicroVMAddress{IP: ip})
	}
	return out
}

// transitionTime keeps the stored transition time while the condition status is
// unchanged, so repeated reconciles do not rewrite it.
func transitionTime(existing []metav1.Condition, c metav1.Condition) metav1.Time {
	for _, e := range existing {
		if e.Type == c.Type && e.Status == c.Status {
			return e.LastTransitionTime
		}
	}
	return metav1.NewTime(time.Now().Truncate(time.Second))
}
