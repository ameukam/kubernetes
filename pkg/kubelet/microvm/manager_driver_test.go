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
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/klog/v2"
	"k8s.io/klog/v2/ktesting"
	microvmtesting "k8s.io/kubernetes/pkg/kubelet/microvm/testing"
)

func TestStartDuringRelistIsKept(t *testing.T) {
	d := microvmtesting.NewDriver()
	d.ListDelay = time.Second
	d.RunReportsRunning = true
	h := start(t, d, Config{})
	h.eventually("driver listed", h.mgr.Healthy)
	d.Restart()
	h.eventually("relisting", func() bool { return d.Lists() == 2 })
	if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").Create(h.ctx, newVM("b", 1), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.eventually("b running", func() bool { return running(h.get("b")) })
	if d.Lists() != 2 || h.mgr.Healthy() {
		t.Fatalf("the relist ended before b started (lists %d, healthy %v); the test needs a longer ListDelay", d.Lists(), h.mgr.Healthy())
	}
	h.eventually("relisted", h.mgr.Healthy)
	h.consistently("b running", 500*time.Millisecond, func() bool { return running(h.get("b")) && d.Has("uid-b") })
}

func TestOrphanStoppedButKnownGuestKept(t *testing.T) {
	d := microvmtesting.NewDriver()
	d.Adopt("uid-orphan")
	d.Adopt("uid-a") // already running from before a kubelet restart
	h := start(t, d, Config{}, newVM("a", 1))
	h.eventually("orphan removed", func() bool { return !d.Has("uid-orphan") })
	if !d.Has("uid-a") {
		t.Error("a guest that still has its MicroVM was removed")
	}
	if run, _, _ := d.Counts(); run != 0 {
		t.Errorf("RunVM called %d times for an adopted guest, want 0", run)
	}
}

func TestNoDecisionBeforeBothViewsSync(t *testing.T) {
	m := NewManager(Config{Driver: microvmtesting.NewDriver().Serve(t), Client: fake.NewClientset()})
	m.synced = func() bool { return true }
	m.actual["uid-orphan"] = nil // driver view present but not marked synced
	m.desired["uid-new"] = newVM("new", 1)
	// A running MicroVM that the unsynced driver view does not show yet is not lost.
	running := newVM("running", 1)
	running.Status.Phase = computev1alpha1.MicroVMRunning
	m.desired["uid-running"] = running
	_, ctx := ktesting.NewTestContext(t)
	for _, uid := range []types.UID{"uid-orphan", "uid-new", "uid-running"} {
		if err := m.sync(ctx, uid); err != errNotSynced {
			t.Errorf("sync(%s) = %v, want errNotSynced", uid, err)
		}
	}
}

// TestDriverCapacity fills a driver that holds one VM. Two MicroVMs that start
// together end with one running and one failed, whichever of the manager or the
// driver rejects it; once the driver is full, the manager fails the next MicroVM
// without calling the driver.
func TestDriverCapacity(t *testing.T) {
	d := microvmtesting.NewDriver()
	d.MaxVMs = 1
	h := start(t, d, Config{}, newVM("a", 1), newVM("b", 1))
	exhausted := func(name string) bool {
		vm := h.get(name)
		return vm != nil && vm.Status.Phase == computev1alpha1.MicroVMFailed &&
			len(vm.Status.Conditions) == 1 && vm.Status.Conditions[0].Reason == "ResourceExhausted"
	}
	h.eventually("one running and one failed", func() bool {
		return (running(h.get("a")) && exhausted("b")) || (running(h.get("b")) && exhausted("a"))
	})
	runs, _, _ := d.Counts()
	if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").Create(h.ctx, newVM("c", 1), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.eventually("c failed", func() bool { return exhausted("c") })
	if run, _, _ := d.Counts(); run != runs {
		t.Errorf("RunVM called %d more times for c, want 0", run-runs)
	}
}

func TestDriverRejectionFails(t *testing.T) {
	d := microvmtesting.NewDriver()
	d.RunErr = status.Error(codes.FailedPrecondition, "snapshot golden not found")
	h := start(t, d, Config{}, newVM("a", 1))
	h.eventually("failed", func() bool {
		vm := h.get("a")
		return vm != nil && vm.Status.Phase == computev1alpha1.MicroVMFailed
	})
	c := h.get("a").Status.Conditions[0]
	if c.Reason != "FailedPrecondition" || c.Message != "snapshot golden not found" {
		t.Errorf("condition = %+v", c)
	}
	time.Sleep(200 * time.Millisecond)
	if run, _, _ := d.Counts(); run != 1 {
		t.Errorf("RunVM retried %d times after a permanent failure, want 1 call", run)
	}
}

func TestDriverRestartRelistsWithoutRerunning(t *testing.T) {
	d := microvmtesting.NewDriver()
	h := start(t, d, Config{}, newVM("a", 1))
	h.eventually("running", func() bool { return running(h.get("a")) })
	d.Restart()
	time.Sleep(300 * time.Millisecond)
	h.eventually("healthy after restart", h.mgr.Healthy)
	if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").Create(h.ctx, newVM("b", 1), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.eventually("b running on the new instance", func() bool { return running(h.get("b")) })
	if run, _, _ := d.Counts(); run != 2 {
		t.Errorf("RunVM called %d times, want 2 (a once, b once)", run)
	}
}

func TestSilentDriverIsUnhealthy(t *testing.T) {
	d := microvmtesting.NewDriver()
	h := start(t, d, Config{})
	h.eventually("healthy", h.mgr.Healthy)
	d.SetSilent(true)
	h.eventually("unhealthy after two silent heartbeat intervals", func() bool { return !h.mgr.Healthy() })
	d.SetSilent(false)
	h.eventually("healthy again", h.mgr.Healthy)
}

// TestBurst runs 256 MicroVMs at once, the per-node target, and checks that each
// costs exactly one status write. The elapsed time is logged, not asserted.
// TestBurstRetriesAreNotPaced refuses the first status write of every MicroVM in a
// burst, as the API server does while its authorizer has not seen a new MicroVM, and
// checks that the retries are not paced across MicroVMs.
func TestBurstRetriesAreNotPaced(t *testing.T) {
	const n = 256
	h := start(t, microvmtesting.NewDriver(), Config{})
	var mu sync.Mutex
	refused := map[string]bool{}
	h.client.PrependReactor("patch", "microvms", func(action clienttesting.Action) (bool, runtime.Object, error) {
		patch := action.(clienttesting.PatchAction)
		mu.Lock()
		defer mu.Unlock()
		if patch.GetSubresource() != "status" || refused[patch.GetName()] {
			return false, nil, nil
		}
		refused[patch.GetName()] = true
		return true, nil, apierrors.NewForbidden(computev1alpha1.Resource("microvms"), patch.GetName(), errors.New("no relationship found"))
	})
	begin := time.Now()
	for i := range n {
		if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").Create(h.ctx, newVM(fmt.Sprintf("vm%d", i), 1), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	h.eventually("all running", func() bool {
		list, err := h.client.ComputeV1alpha1().MicroVMs("ns").List(h.ctx, metav1.ListOptions{})
		if err != nil || len(list.Items) != n {
			return false
		}
		for i := range list.Items {
			if !running(&list.Items[i]) {
				return false
			}
		}
		return true
	})
	// A shared 10/s retry bucket would need more than 15s for the 156 retries past
	// its burst of 100.
	if elapsed := time.Since(begin); elapsed > 5*time.Second {
		t.Errorf("%d MicroVMs with one refused status write each took %s to run", n, elapsed)
	}
	if logs := klog.FromContext(h.ctx).GetSink().(ktesting.Underlier).GetBuffer().String(); strings.Contains(logs, "Failed to sync MicroVM") {
		t.Error("a refused write that was retried was logged as an error")
	}
}

func TestBurst(t *testing.T) {
	const n = 256
	h := start(t, microvmtesting.NewDriver(), Config{})
	begin := time.Now()
	for i := range n {
		if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").Create(h.ctx, newVM(fmt.Sprintf("vm%d", i), 1), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	h.eventually("all running", func() bool {
		list, err := h.client.ComputeV1alpha1().MicroVMs("ns").List(h.ctx, metav1.ListOptions{})
		if err != nil {
			return false
		}
		for i := range list.Items {
			if !running(&list.Items[i]) {
				return false
			}
		}
		return len(list.Items) == n
	})
	t.Logf("%d MicroVMs running after %s", n, time.Since(begin))
	time.Sleep(200 * time.Millisecond)
	patches := h.statusPatches()
	if len(patches) != n {
		t.Errorf("%d MicroVMs got status writes, want %d", len(patches), n)
	}
	for name, c := range patches {
		if c != 1 {
			t.Errorf("%s: %d status writes, want 1", name, c)
		}
	}
}
