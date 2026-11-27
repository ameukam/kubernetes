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
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/component-base/metrics"
	metricstestutil "k8s.io/component-base/metrics/testutil"
	"k8s.io/klog/v2"
	"k8s.io/klog/v2/ktesting"
	drvapi "k8s.io/kubelet/pkg/apis/microvm/v1alpha1"
	"k8s.io/kubernetes/pkg/features"
	kubeletmetrics "k8s.io/kubernetes/pkg/kubelet/metrics"
	microvmtesting "k8s.io/kubernetes/pkg/kubelet/microvm/testing"
)

const testNode = "node-1"

func newVM(name string, vcpus int32) *computev1alpha1.MicroVM {
	return &computev1alpha1.MicroVM{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID("uid-" + name), Generation: 1},
		Spec: computev1alpha1.MicroVMSpec{
			NodeName:   testNode,
			Resources:  computev1alpha1.MicroVMResources{VCPUCount: vcpus, Memory: resource.MustParse("256Mi")},
			BootSource: computev1alpha1.MicroVMBootSource{Snapshot: &computev1alpha1.MicroVMSnapshotSource{Name: "golden"}},
		},
	}
}

type harness struct {
	t      *testing.T
	ctx    context.Context
	client *fake.Clientset
	driver *microvmtesting.Driver
	mgr    *Manager
}

// start runs a manager against a fake API server and a fake driver. A nil driver
// leaves the manager waiting for one to register.
func start(t *testing.T, d *microvmtesting.Driver, cfg Config, objs ...*computev1alpha1.MicroVM) *harness {
	t.Helper()
	// Buffered, so that tests can check what was logged.
	logger := ktesting.NewLogger(t, ktesting.NewConfig(ktesting.BufferLogs(true)))
	ctx, cancel := context.WithCancel(klog.NewContext(context.Background(), logger))
	client := fake.NewClientset()
	// The fake API server sets no resource versions. Creates and updates from the
	// tests stand for other writers and get a new one, so the manager can tell them
	// from a cache that has not caught up with its own writes.
	var rv atomic.Int64
	client.PrependReactor("*", "microvms", func(action clienttesting.Action) (bool, runtime.Object, error) {
		if action.GetVerb() == "create" || action.GetVerb() == "update" {
			obj := action.(interface{ GetObject() runtime.Object }).GetObject()
			obj.(metav1.Object).SetResourceVersion(strconv.FormatInt(rv.Add(1), 10))
		}
		return false, nil, nil
	})
	for _, vm := range objs {
		if _, err := client.ComputeV1alpha1().MicroVMs(vm.Namespace).Create(ctx, vm, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	cfg.NodeName, cfg.Client = testNode, client
	if d != nil {
		cfg.Driver = d.Serve(t)
	}
	m := NewManager(cfg)
	done := make(chan struct{})
	go func() { m.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
	return &harness{t: t, ctx: ctx, client: client, driver: d, mgr: m}
}

func (h *harness) get(name string) *computev1alpha1.MicroVM {
	vm, err := h.client.ComputeV1alpha1().MicroVMs("ns").Get(h.ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil
	}
	return vm
}

func (h *harness) consistently(what string, d time.Duration, cond func() bool) {
	h.t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		if !cond() {
			h.t.Fatalf("no longer %s", what)
		}
	}
}

func (h *harness) eventually(what string, cond func() bool) {
	h.t.Helper()
	if err := wait.PollUntilContextTimeout(h.ctx, 10*time.Millisecond, wait.ForeverTestTimeout, true,
		func(context.Context) (bool, error) { return cond(), nil }); err != nil {
		h.t.Fatalf("timed out waiting for %s", what)
	}
}

// statusPatches counts status writes per MicroVM name.
func (h *harness) statusPatches() map[string]int {
	out := map[string]int{}
	for _, a := range h.client.Actions() {
		if p, ok := a.(clienttesting.PatchAction); ok && p.GetSubresource() == "status" {
			out[p.GetName()]++
		}
	}
	return out
}

func running(vm *computev1alpha1.MicroVM) bool {
	return vm != nil && vm.Status.Phase == computev1alpha1.MicroVMRunning
}

func TestRunReportsOnceWithDualStackAddresses(t *testing.T) {
	h := start(t, microvmtesting.NewDriver(), Config{}, newVM("a", 1), newVM("b", 1))
	h.eventually("both running", func() bool { return running(h.get("a")) && running(h.get("b")) })

	vm := h.get("a")
	if len(vm.Status.Addresses) != 2 || vm.Status.Addresses[0].IP != "10.244.1.7" || vm.Status.Addresses[1].IP != "fd00:10:244:1::7" {
		t.Errorf("addresses = %v, want one IPv4 and one IPv6", vm.Status.Addresses)
	}
	if len(vm.Status.Conditions) != 1 || vm.Status.Conditions[0].Type != computev1alpha1.MicroVMConditionReady ||
		vm.Status.Conditions[0].Status != metav1.ConditionTrue {
		t.Errorf("conditions = %v, want Ready=True", vm.Status.Conditions)
	}
	if vm.Status.ObservedGeneration == nil || *vm.Status.ObservedGeneration != 1 {
		t.Errorf("observedGeneration = %v, want 1", vm.Status.ObservedGeneration)
	}
	// Let any redundant reconciles happen before counting writes.
	time.Sleep(200 * time.Millisecond)
	for _, a := range h.client.Actions() {
		if p, ok := a.(clienttesting.PatchAction); ok && !strings.Contains(string(p.GetPatch()), `"uid":"uid-`) {
			t.Errorf("status patch without a UID precondition: %s", p.GetPatch())
		}
	}
	if run, _, _ := h.driver.Counts(); run != 2 {
		t.Errorf("RunVM called %d times, want 2", run)
	}
	for name, n := range h.statusPatches() {
		if n != 1 {
			t.Errorf("%s: %d status writes, want 1", name, n)
		}
	}
}

// TestStatusChangedElsewhereIsRestored has another writer mark a running MicroVM not
// ready, as a controller does when the node stops reporting, and checks that the
// manager writes the driver's view back.
func TestStatusChangedElsewhereIsRestored(t *testing.T) {
	h := start(t, microvmtesting.NewDriver(), Config{}, newVM("a", 1))
	h.eventually("a running", func() bool { return running(h.get("a")) })
	vm := h.get("a")
	meta.SetStatusCondition(&vm.Status.Conditions, metav1.Condition{
		Type: computev1alpha1.MicroVMConditionReady, Status: metav1.ConditionFalse,
		Reason: "NodeNotReady", Message: "node node-1 is not ready", ObservedGeneration: vm.Generation,
	})
	if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").UpdateStatus(h.ctx, vm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.eventually("a ready again", func() bool {
		vm := h.get("a")
		return vm != nil && meta.IsStatusConditionTrue(vm.Status.Conditions, computev1alpha1.MicroVMConditionReady)
	})
}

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

// TestMetrics checks that each MicroVM start is observed once, and that driver calls
// are observed by method and result.
func TestMetrics(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.MicroVM, true)
	kubeletmetrics.Register()
	count := func(m metrics.ObserverMetric) uint64 {
		t.Helper()
		n, err := metricstestutil.GetHistogramMetricCount(m)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	runVM := kubeletmetrics.MicroVMDriverOperationsDuration.WithLabelValues("RunVM", codes.OK.String())
	starts, runs := count(kubeletmetrics.MicroVMStartDuration.ObserverMetric), count(runVM)

	h := start(t, microvmtesting.NewDriver(), Config{}, newVM("a", 1), newVM("b", 1))
	h.eventually("running", func() bool { return running(h.get("a")) && running(h.get("b")) })
	vm := h.get("a")
	vm.Status.Conditions[0].Status = metav1.ConditionFalse
	if _, err := h.client.ComputeV1alpha1().MicroVMs("ns").UpdateStatus(h.ctx, vm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	h.eventually("a ready again", func() bool { return running(h.get("a")) })
	// The manager observes a start just after its status write lands.
	startsSince := func() uint64 { return count(kubeletmetrics.MicroVMStartDuration.ObserverMetric) - starts }
	h.eventually("two starts observed", func() bool { return startsSince() >= 2 })
	h.consistently("two starts observed", 200*time.Millisecond, func() bool { return startsSince() == 2 })
	if n := count(runVM) - runs; n != 2 {
		t.Errorf("%d successful RunVM calls observed, want 2", n)
	}
}

// TestEventsAreLimited records a failure event per MicroVM, as after a node restart,
// and checks that only a burst is recorded and that long driver messages are cut.
func TestEventsAreLimited(t *testing.T) {
	recorder := record.NewFakeRecorder(1000)
	m := NewManager(Config{Recorder: recorder})
	for i := range 4 * eventBurst {
		m.event(newVM(fmt.Sprintf("vm-%d", i), 1), v1.EventTypeWarning, ReasonGuestLost, strings.Repeat("x", 4*maxEventMessageLength))
	}
	events := drain(recorder)
	// The limiter may refill a token or two while the loop runs.
	if len(events) < eventBurst || len(events) > eventBurst+2 {
		t.Errorf("%d events recorded, want about %d", len(events), eventBurst)
	}
	if want := len("Warning "+ReasonGuestLost+" ") + maxEventMessageLength; len(events[0]) != want {
		t.Errorf("event of %d bytes, want %d", len(events[0]), want)
	}
}

func drain(recorder *record.FakeRecorder) []string {
	var events []string
	for {
		select {
		case e := <-recorder.Events:
			events = append(events, e)
		default:
			return events
		}
	}
}

// TestStartDuringRelistIsKept starts a MicroVM while the manager relists the driver,
// with a list that predates the new guest, and checks that the guest is not taken
// for lost. RunVM reports the guest running, so the MicroVM is Running before the
// relist ends.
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
