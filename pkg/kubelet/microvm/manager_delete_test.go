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
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"


	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"
	drvapi "k8s.io/kubelet/pkg/apis/microvm/v1alpha1"
	microvmtesting "k8s.io/kubernetes/pkg/kubelet/microvm/testing"
)

func TestDeletionWaitsForGuestThenConfirms(t *testing.T) {
	h := start(t, microvmtesting.NewDriver(), Config{}, newVM("a", 1))
	h.eventually("running", func() bool { return running(h.get("a")) })

	// The API server marks a bound MicroVM Terminating instead of deleting it.
	vm := h.get("a")
	now := metav1.NewTime(time.Now().Add(2 * time.Second))
	grace := int64(2)
	vm.DeletionTimestamp, vm.DeletionGracePeriodSeconds = &now, &grace
	if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").Update(h.ctx, vm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.eventually("object deleted", func() bool { return h.get("a") == nil })
	if _, stop, remove := h.driver.Counts(); stop != 1 || remove != 1 {
		t.Errorf("StopVM/RemoveVM = %d/%d, want 1/1", stop, remove)
	}
	if h.driver.Has("uid-a") {
		t.Error("guest still held by the driver after its object was deleted")
	}
	for _, a := range h.client.Actions() {
		if d, ok := a.(clienttesting.DeleteAction); ok {
			opts := d.GetDeleteOptions()
			if opts.GracePeriodSeconds == nil || *opts.GracePeriodSeconds != 0 ||
				opts.Preconditions == nil || opts.Preconditions.UID == nil || *opts.Preconditions.UID != "uid-a" {
				t.Errorf("delete options = %+v, want grace 0 and a UID precondition", opts)
			}
		}
	}
}

// TestConfirmedDeletionIsNotRepeated keeps a confirmed deletion from the informer, as
// a lagging watch would, and checks that a relist after it does not make the node
// delete the MicroVM again.
func TestConfirmedDeletionIsNotRepeated(t *testing.T) {
	d := microvmtesting.NewDriver()
	h := start(t, d, Config{}, newVM("a", 1))
	h.eventually("running", func() bool { return running(h.get("a")) })
	var deletes atomic.Int32
	h.client.PrependReactor("delete", "microvms", func(clienttesting.Action) (bool, runtime.Object, error) {
		deletes.Add(1)
		return true, nil, nil
	})

	vm := h.get("a")
	now := metav1.NewTime(time.Now().Add(2 * time.Second))
	grace := int64(2)
	vm.DeletionTimestamp, vm.DeletionGracePeriodSeconds = &now, &grace
	if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").Update(h.ctx, vm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.eventually("deletion confirmed", func() bool { return deletes.Load() >= 1 })
	d.Restart() // the relist requeues every MicroVM the manager knows
	time.Sleep(500 * time.Millisecond)
	if n := deletes.Load(); n != 1 {
		t.Errorf("deletion confirmed %d times, want 1", n)
	}
}

// TestFailedGuestIsRemoved has the driver report a guest FAILED, and checks that the
// MicroVM keeps the reason of the failure, that the guest is removed from the driver,
// and that this frees the driver's capacity for the next MicroVM.
func TestFailedGuestIsRemoved(t *testing.T) {
	d := microvmtesting.NewDriver()
	d.MaxVMs = 1
	h := start(t, d, Config{}, newVM("a", 1))
	h.eventually("running", func() bool { return running(h.get("a")) })
	d.SetState("uid-a", drvapi.VMState_FAILED, "GuestCrashed")
	h.eventually("guest removed", func() bool { return !d.Has("uid-a") })
	vm := h.get("a")
	if vm.Status.Phase != computev1alpha1.MicroVMFailed || vm.Status.Conditions[0].Reason != "GuestCrashed" {
		t.Errorf("status = %+v, want Failed with the reason GuestCrashed", vm.Status)
	}
	if len(vm.Status.Addresses) != 0 {
		t.Errorf("a Failed MicroVM kept its addresses: %v", vm.Status.Addresses)
	}
	if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").Create(h.ctx, newVM("b", 1), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.eventually("b running in the freed capacity", func() bool { return running(h.get("b")) })
}

// TestRepeatedMarkIsRestored has another writer mark a running MicroVM not ready twice
// with identical statuses, as a controller can, and checks that both are undone.
func TestRepeatedMarkIsRestored(t *testing.T) {
	h := start(t, microvmtesting.NewDriver(), Config{}, newVM("a", 1))
	h.eventually("a running", func() bool { return running(h.get("a")) })
	mark := metav1.Condition{
		Type: computev1alpha1.MicroVMConditionReady, Status: metav1.ConditionFalse, Reason: "NodeNotReady",
		ObservedGeneration: 1, LastTransitionTime: metav1.NewTime(time.Unix(1000, 0)),
	}
	ready := func() bool {
		vm := h.get("a")
		return vm != nil && meta.IsStatusConditionTrue(vm.Status.Conditions, computev1alpha1.MicroVMConditionReady)
	}
	for i := range 2 {
		vm := h.get("a")
		vm.Status.Conditions = []metav1.Condition{mark}
		if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").UpdateStatus(h.ctx, vm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		h.eventually(fmt.Sprintf("ready again after mark %d", i+1), ready)
	}
}

// TestSlowStopsDoNotBlockStarts deletes more MicroVMs than there are workers, with
// guests that take seconds to stop, and checks that a new MicroVM still starts at once.
func TestSlowStopsDoNotBlockStarts(t *testing.T) {
	d := microvmtesting.NewDriver()
	d.StopDelay = 5 * time.Second
	var vms []*computev1alpha1.MicroVM
	for i := range 8 {
		vms = append(vms, newVM(fmt.Sprintf("old%d", i), 1))
	}
	h := start(t, d, Config{Workers: 4}, vms...)
	for _, vm := range vms {
		h.eventually(vm.Name+" running", func() bool { return running(h.get(vm.Name)) })
		terminating := h.get(vm.Name)
		deadline := metav1.NewTime(time.Now().Add(30 * time.Second))
		grace := int64(30)
		terminating.DeletionTimestamp, terminating.DeletionGracePeriodSeconds = &deadline, &grace
		if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").Update(h.ctx, terminating, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	begin := time.Now()
	if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").Create(h.ctx, newVM("new", 1), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.eventually("new running", func() bool { return running(h.get("new")) })
	if elapsed := time.Since(begin); elapsed > 2*time.Second {
		t.Errorf("a new MicroVM took %s to start while guests were stopping", elapsed)
	}
}

// TestDriverValuesAreSanitized checks that addresses and reasons from the driver that
// MicroVM status would reject are dropped or replaced instead of failing every write.
func TestDriverValuesAreSanitized(t *testing.T) {
	d := microvmtesting.NewDriver()
	d.Addresses = []string{"169.254.1.1", "10.0.0.5", "10.0.0.6", "not-an-ip", "fd00::5"}
	h := start(t, d, Config{}, newVM("a", 1))
	h.eventually("a running", func() bool { return running(h.get("a")) })
	var got []string
	for _, a := range h.get("a").Status.Addresses {
		got = append(got, a.IP)
	}
	if want := []string{"10.0.0.5", "fd00::5"}; !slices.Equal(got, want) {
		t.Errorf("addresses = %v, want %v", got, want)
	}
	d.SetState("uid-a", drvapi.VMState_FAILED, "out of memory!")
	h.eventually("a failed", func() bool {
		vm := h.get("a")
		return vm != nil && vm.Status.Phase == computev1alpha1.MicroVMFailed
	})
	if cond := h.get("a").Status.Conditions[0]; cond.Reason != "GuestFailed" || !strings.Contains(cond.Message, "out of memory!") {
		t.Errorf("condition = %+v, want reason GuestFailed and the driver's reason in the message", cond)
	}
}

// TestDeletionStopsUnlistedGuest deletes a MicroVM that the driver does not list, as
// after a RunVM that timed out, and checks that the guest is still stopped and removed
// before the deletion is confirmed.
func TestDeletionStopsUnlistedGuest(t *testing.T) {
	vm := newVM("a", 1)
	deadline := metav1.NewTime(time.Now().Add(30 * time.Second))
	grace := int64(30)
	vm.DeletionTimestamp, vm.DeletionGracePeriodSeconds = &deadline, &grace
	d := microvmtesting.NewDriver()
	h := start(t, d, Config{}, vm)
	h.eventually("deletion confirmed", func() bool { return h.get("a") == nil })
	if _, stop, remove := d.Counts(); stop != 1 || remove != 1 {
		t.Errorf("StopVM/RemoveVM called %d/%d times, want 1/1", stop, remove)
	}
}

// TestLostGuestFails restarts the driver without its guests, as after a node restart
// without a graceful shutdown, and checks that the running MicroVM fails with reason
// GuestLost instead of running again.
func TestLostGuestFails(t *testing.T) {
	d := microvmtesting.NewDriver()
	recorder := record.NewFakeRecorder(10)
	h := start(t, d, Config{Recorder: recorder}, newVM("a", 1))
	h.eventually("a running", func() bool { return running(h.get("a")) })
	d.Reboot()
	h.eventually("a failed", func() bool {
		vm := h.get("a")
		return vm != nil && vm.Status.Phase == computev1alpha1.MicroVMFailed
	})
	if reason := h.get("a").Status.Conditions[0].Reason; reason != ReasonGuestLost {
		t.Errorf("reason = %s, want %s", reason, ReasonGuestLost)
	}
	if run, _, _ := d.Counts(); run != 1 {
		t.Errorf("RunVM called %d times, want 1: a lost guest must not run again", run)
	}
	if events := drain(recorder); len(events) != 1 || !strings.HasPrefix(events[0], "Warning "+ReasonGuestLost+" ") {
		t.Errorf("events = %q, want one Warning %s", events, ReasonGuestLost)
	}
}

// TestStartDuringRelistIsKept starts a MicroVM while the manager relists the driver,
// with a list that predates the new guest, and checks that the guest is not taken
// for lost. RunVM reports the guest running, so the MicroVM is Running before the
// relist ends.
