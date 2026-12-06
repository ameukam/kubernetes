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
	"sync/atomic"
	"testing"
	"time"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	drvapi "k8s.io/kubelet/pkg/apis/microvm/v1alpha1"
	microvmtesting "k8s.io/kubernetes/pkg/kubelet/microvm/testing"
)

// TestShutdown checks that a node shutdown stops the guests, marks their MicroVMs
// Failed with reason NodeShutdown, and starts no MicroVM until it is canceled.
func TestShutdown(t *testing.T) {
	var shuttingDown atomic.Bool
	d := microvmtesting.NewDriver()
	d.StopDelay = time.Second
	h := start(t, d, Config{ShuttingDown: shuttingDown.Load}, newVM("a", 1), newVM("b", 1), newVM("crashed", 1))
	h.eventually("running", func() bool {
		return running(h.get("a")) && running(h.get("b")) && running(h.get("crashed"))
	})
	// A MicroVM that failed just before the shutdown, while its guest is still
	// being removed, keeps its reason.
	d.SetState("uid-crashed", drvapi.VMState_FAILED, "GuestCrashed")
	h.eventually("crashed failed", func() bool {
		vm := h.get("crashed")
		return vm != nil && vm.Status.Phase == computev1alpha1.MicroVMFailed
	})

	shuttingDown.Store(true)
	h.mgr.Shutdown(h.ctx, 5*time.Second)
	if d.Has("uid-a") || d.Has("uid-b") {
		// Stopped guests of Failed MicroVMs are then removed in the background.
		h.eventually("guests removed", func() bool { return !d.Has("uid-a") && !d.Has("uid-b") })
	}
	stoppedForShutdown := func(name string) bool {
		vm := h.get(name)
		return vm != nil && vm.Status.Phase == computev1alpha1.MicroVMFailed &&
			len(vm.Status.Conditions) == 1 && vm.Status.Conditions[0].Reason == ReasonNodeShutdown
	}
	for _, name := range []string{"a", "b"} {
		if !stoppedForShutdown(name) {
			t.Errorf("%s: status %+v, want Failed with reason %s", name, h.get(name).Status, ReasonNodeShutdown)
		}
	}

	if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").Create(h.ctx, newVM("c", 1), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if run, _, _ := d.Counts(); run != 3 {
		t.Errorf("RunVM called %d times while the node was shutting down, want 3", run)
	}
	shuttingDown.Store(false) // the shutdown is canceled
	h.eventually("c running", func() bool { return running(h.get("c")) })
	time.Sleep(200 * time.Millisecond)
	for _, name := range []string{"a", "b"} {
		if !stoppedForShutdown(name) {
			t.Errorf("%s: status changed after the canceled shutdown: %+v", name, h.get(name).Status)
		}
	}
	if reason := h.get("crashed").Status.Conditions[0].Reason; reason != "GuestCrashed" {
		t.Errorf("crashed: reason = %s, want GuestCrashed kept through the shutdown", reason)
	}
}
