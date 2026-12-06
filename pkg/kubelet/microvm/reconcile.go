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
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	drvapi "k8s.io/kubelet/pkg/apis/microvm/v1alpha1"
)

// Run starts the manager and blocks until ctx is done.
func (m *Manager) Run(ctx context.Context) {
	logger := klog.FromContext(ctx)
	defer m.queue.ShutDown()

	// The resync reconciles every MicroVM periodically, which repairs what a missed
	// event or a lost race would leave behind.
	factory := informers.NewSharedInformerFactoryWithOptions(m.cfg.Client, resyncPeriod,
		informers.WithTweakListOptions(func(o *metav1.ListOptions) {
			o.FieldSelector = fields.OneTermEqualSelector("spec.nodeName", m.cfg.NodeName).String()
		}))
	informer := factory.Compute().V1alpha1().MicroVMs().Informer()
	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { m.setDesired(obj) },
		UpdateFunc: func(_, obj any) { m.setDesired(obj) },
		DeleteFunc: m.deleteDesired,
	}); err != nil {
		logger.Error(err, "Failed to watch MicroVMs")
		return
	}
	m.synced = informer.HasSynced
	factory.Start(ctx.Done())

	go m.runDriver(ctx)
	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
		return
	}
	logger.Info("MicroVM manager started", "node", m.cfg.NodeName, "workers", m.cfg.Workers)
	var wg sync.WaitGroup
	for i := 0; i < m.cfg.Workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for m.processNext(ctx) {
			}
		}()
	}
	<-ctx.Done()
	m.queue.ShutDown()
	wg.Wait()
}


func (m *Manager) processNext(ctx context.Context) bool {
	uid, quit := m.queue.Get()
	if quit {
		return false
	}
	defer m.queue.Done(uid)
	if err := m.sync(ctx, uid); err != nil {
		logger := klog.FromContext(ctx)
		switch {
		case errors.Is(err, errNotSynced), errors.Is(err, errShuttingDown):
		case apierrors.IsForbidden(err) && m.queue.NumRequeues(uid) < quietForbiddenRetries:
			logger.V(4).Info("MicroVM write refused, retrying", "uid", uid, "err", err)
		default:
			logger.Error(err, "Failed to sync MicroVM", "uid", uid)
		}
		m.queue.AddRateLimited(uid)
		return true
	}
	m.queue.Forget(uid)
	return true
}


// sync brings one MicroVM to its desired state.
func (m *Manager) sync(ctx context.Context, uid types.UID) error {
	m.mu.Lock()
	vm := m.desired[uid]
	st, running := m.actual[uid]
	ready := m.driverSynced && m.synced != nil && m.synced()
	m.mu.Unlock()

	switch {
	case vm == nil:
		if !running {
			return nil
		}
		// Only remove a guest once both views are complete: a partial API list
		// would otherwise stop healthy guests.
		if !ready {
			return errNotSynced
		}
		return m.stopInBackground(ctx, uid, m.cfg.OrphanStopTimeout)
	case vm.DeletionTimestamp != nil:
		// Confirming a deletion tells the API server the guest is gone, so the
		// driver's view must be complete first.
		if !ready {
			return errNotSynced
		}
		// Stop and remove the guest even when the driver does not list it: its view
		// can be stale, for example after a RunVM that timed out, and both calls
		// succeed for unknown VMs.
		m.mu.Lock()
		_, done := m.stopped[uid]
		m.mu.Unlock()
		if !done {
			return m.stopInBackground(ctx, uid, stopTimeout(vm))
		}
		return m.confirmDelete(ctx, vm)
	case vm.Status.Phase == computev1alpha1.MicroVMFailed:
		// A Failed MicroVM is not restarted and keeps the status of its first
		// failure; its guest is removed so that it no longer holds resources or
		// counts against the driver's capacity.
		if running {
			return m.stopInBackground(ctx, uid, minStopTimeout)
		}
		return nil
	case !running:
		if !ready {
			return errNotSynced
		}
		if vm.Status.Phase == computev1alpha1.MicroVMRunning {
			// The driver no longer has a guest that ran. Like a Pod that cannot
			// restart, the MicroVM fails rather than running again.
			return m.writeStatus(ctx, vm, failedStatus(vm, ReasonGuestLost, guestLostMessage))
		}
		return m.start(ctx, vm)
	default:
		want := statusFor(vm, st)
		if st.GetState() == drvapi.VMState_STOPPED && m.shuttingDown() {
			want = failedStatus(vm, ReasonNodeShutdown, nodeShutdownMessage)
		}
		return m.writeStatus(ctx, vm, want)
	}
}

// start admits a MicroVM against the driver's capacity and asks the driver to run it.
func (m *Manager) start(ctx context.Context, vm *computev1alpha1.MicroVM) error {
	if m.shuttingDown() {
		return errShuttingDown
	}
	if msg, ok := m.admit(); !ok {
		return m.writeStatus(ctx, vm, failedStatus(vm, codes.ResourceExhausted.String(), msg))
	}
	req := &drvapi.RunVMRequest{
		Vm:         &drvapi.VMRef{Uid: string(vm.UID), Namespace: vm.Namespace, Name: vm.Name},
		Generation: vm.Generation,
		Resources: &drvapi.Resources{
			VcpuCount:   vm.Spec.Resources.VCPUCount,
			MemoryBytes: vm.Spec.Resources.Memory.Value(),
		},
	}
	switch b := vm.Spec.BootSource; {
	case b.Snapshot != nil:
		req.Boot = &drvapi.RunVMRequest_Snapshot{Snapshot: &drvapi.SnapshotBoot{Name: b.Snapshot.Name}}
	case b.Kernel != nil:
		req.Boot = &drvapi.RunVMRequest_Kernel{Kernel: &drvapi.KernelBoot{
			Kernel: b.Kernel.Kernel, RootDisk: b.Kernel.RootDisk, CommandLine: b.Kernel.CommandLine}}
	}
	cctx, cancel := context.WithTimeout(ctx, driverCallTimeout)
	defer cancel()
	drv, _ := m.currentDriver()
	if drv == nil {
		return errNotSynced
	}
	begin := time.Now()
	resp, err := drv.RunVM(cctx, req)
	observeDriverCall("RunVM", begin, err)
	if err != nil {
		switch status.Code(err) {
		case codes.InvalidArgument, codes.AlreadyExists, codes.FailedPrecondition, codes.ResourceExhausted:
			return m.writeStatus(ctx, vm, failedStatus(vm, status.Code(err).String(), status.Convert(err).Message()))
		default:
			return fmt.Errorf("RunVM %s/%s: %w", vm.Namespace, vm.Name, err)
		}
	}
	if resp.GetStatus() != nil {
		m.mu.Lock()
		if m.driver != drv {
			// The driver changed meanwhile; the new one's list decides.
			m.mu.Unlock()
			return errNotSynced
		}
		if _, seen := m.actual[vm.UID]; !seen {
			m.actual[vm.UID] = resp.GetStatus()
		}
		st := m.actual[vm.UID]
		if m.startedWhileListing != nil {
			m.startedWhileListing[vm.UID] = st
		}
		m.mu.Unlock()
		return m.writeStatus(ctx, vm, statusFor(vm, st))
	}
	return nil
}

// admit fails a MicroVM early when the driver already holds max_vms VMs. The driver
// remains the authority: concurrent starts can all pass this check, and the driver
// then rejects the excess with ResourceExhausted, which fails them the same way.
func (m *Manager) admit() (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.maxVMs > 0 && int64(len(m.actual)) >= m.maxVMs {
		return fmt.Sprintf("the MicroVM driver already holds %d VMs, its maximum", len(m.actual)), false
	}
	return "", true
}

