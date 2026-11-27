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

// Package microvm runs the MicroVMs assigned to this node through a node-local
// VMM driver and reports their status.
//
// The manager keeps no state on disk. What should run comes from the API server
// (MicroVMs with spec.nodeName set to this node); what does run comes from the
// driver (ListVMs and WatchVMs). Each MicroVM UID is reconciled by one worker at a
// time, and workers run in parallel so that a burst of MicroVMs is not serialized
// behind a single queue.
package microvm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"sync"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	utilvalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	drvapi "k8s.io/kubelet/pkg/apis/microvm/v1alpha1"
	apivalidation "k8s.io/kubernetes/pkg/apis/core/validation"
	"k8s.io/kubernetes/pkg/kubelet/metrics"
)

const (
	// defaultHeartbeat is used when the driver does not announce its heartbeat interval.
	defaultHeartbeat = 5 * time.Second
	// driverCallTimeout bounds RunVM, RemoveVM, ListVMs and GetInfo.
	driverCallTimeout = 30 * time.Second
	// minStopTimeout is the shortest graceful stop given to a guest being deleted.
	minStopTimeout = time.Second
	// maxDriverBackoff caps the delay between attempts to reconnect to the driver.
	maxDriverBackoff = 5 * time.Second
	// minRetryDelay and maxRetryDelay bound the per-MicroVM backoff after a failed sync.
	minRetryDelay = 5 * time.Millisecond
	maxRetryDelay = 30 * time.Second
	// quietForbiddenRetries is how many refused writes in a row are logged only at
	// high verbosity, about 5s of backoff: the API server can refuse writes to a new
	// MicroVM until its authorizer has seen the MicroVM.
	quietForbiddenRetries = 10
	// resyncPeriod is how often every MicroVM is reconciled even without changes.
	resyncPeriod = 5 * time.Minute
	// eventRate and eventBurst limit the MicroVM events the manager records: a node
	// restart fails every MicroVM at once, and the kubelet's event queue is shared
	// with Pods. The MicroVMs' status keeps every reason.
	eventRate  = 5
	eventBurst = 50
	// maxEventMessageLength caps event messages, which can carry driver text.
	maxEventMessageLength = 1024
	// Limits of metav1.Condition, which driver-supplied values must fit.
	maxConditionReasonLength  = 1024
	maxConditionMessageLength = 32 * 1024
)

const (
	// ReasonGuestLost is the reason of a MicroVM that failed because its driver no
	// longer has the guest that ran, for example after the node restarted without a
	// graceful shutdown.
	ReasonGuestLost  = "GuestLost"
	guestLostMessage = "The MicroVM driver no longer has the guest, for example because the node restarted."
)

// conditionReasonPattern is the reason format metav1.Condition accepts.
var conditionReasonPattern = regexp.MustCompile(`^[A-Za-z]([A-Za-z0-9_,:]*[A-Za-z0-9_])?$`)

// errNotSynced means a decision needs both the API view and the driver view.
var errNotSynced = errors.New("waiting for the API server and the driver to sync")

// errShuttingDown defers the start of a MicroVM while the node is shutting down.
var errShuttingDown = errors.New("the node is shutting down")

// Config configures a Manager.
type Config struct {
	// NodeName is this node; only MicroVMs bound to it are run.
	NodeName string
	// Client talks to the API server. It should not share its rate limiter with
	// the rest of the kubelet: a burst of MicroVMs needs one status write each.
	Client kubernetes.Interface
	// Driver is the node's MicroVM driver. Leave it nil when the driver registers
	// through the kubelet plugin manager (see RegistrationHandler).
	Driver drvapi.MicroVMDriverClient
	// Workers is how many MicroVMs are reconciled in parallel. Default 32.
	Workers int
	// OrphanStopTimeout is the graceful stop given to guests whose MicroVM no
	// longer exists. Default 10s.
	OrphanStopTimeout time.Duration
	// ShuttingDown reports whether the node is shutting down; no MicroVM is started
	// meanwhile. Nil means never.
	ShuttingDown func() bool
	// Recorder records the failures of MicroVMs as events. Nil records none.
	Recorder record.EventRecorder
}

// Manager reconciles MicroVMs bound to this node with the driver.
type Manager struct {
	cfg    Config
	queue  workqueue.TypedRateLimitingInterface[types.UID]
	synced cache.InformerSynced

	mu      sync.Mutex
	desired map[types.UID]*computev1alpha1.MicroVM
	actual  map[types.UID]*drvapi.VMStatus
	written map[types.UID]writtenStatus
	// confirmed holds the MicroVMs whose deletion this node confirmed, until the
	// informer drops them: events from a lagging informer must not make the node
	// delete them again.
	confirmed map[types.UID]struct{}
	// stopping holds the guests being stopped and removed in the background, so
	// that a graceful stop does not hold a worker; stopped, the ones that were.
	stopping map[types.UID]struct{}
	stopped  map[types.UID]struct{}
	// firstSeen holds when the MicroVMs that have not started yet were first seen.
	firstSeen map[types.UID]time.Time
	events    *rate.Limiter
	// startedWhileListing holds the guests that RunVM reported while a ListVMs was
	// in flight, and is nil otherwise: the list can predate them, and replacing the
	// driver's view with it must not make them look lost.
	startedWhileListing map[types.UID]*drvapi.VMStatus
	driverSynced        bool
	healthy             bool
	// maxVMs is the most VMs the driver announced it can hold; 0 means no limit.
	maxVMs int64

	driver     drvapi.MicroVMDriverClient
	driverName string
	driverConn io.Closer
	// driverChanged is closed and replaced whenever the driver changes.
	driverChanged chan struct{}
}

// NewManager returns a Manager. Call Run to start it.
func NewManager(cfg Config) *Manager {
	if cfg.Workers <= 0 {
		cfg.Workers = 32
	}
	if cfg.OrphanStopTimeout <= 0 {
		cfg.OrphanStopTimeout = 10 * time.Second
	}
	return &Manager{
		cfg: cfg,
		queue: workqueue.NewTypedRateLimitingQueueWithConfig(
			// Per-MicroVM backoff only: the default controller limiter's shared
			// 10/s bucket would pace the retries of a whole burst, for example
			// status writes refused until the authorizer sees a new MicroVM.
			workqueue.NewTypedItemExponentialFailureRateLimiter[types.UID](minRetryDelay, maxRetryDelay),
			workqueue.TypedRateLimitingQueueConfig[types.UID]{Name: "microvm"},
		),
		desired:       map[types.UID]*computev1alpha1.MicroVM{},
		actual:        map[types.UID]*drvapi.VMStatus{},
		written:       map[types.UID]writtenStatus{},
		confirmed:     map[types.UID]struct{}{},
		stopping:      map[types.UID]struct{}{},
		stopped:       map[types.UID]struct{}{},
		firstSeen:     map[types.UID]time.Time{},
		events:        rate.NewLimiter(eventRate, eventBurst),
		driver:        cfg.Driver,
		driverChanged: make(chan struct{}),
	}
}

// setDriver installs the node's driver, or removes it when drv is nil. Decisions
// that need the driver's view wait until the new driver has been listed.
func (m *Manager) setDriver(name string, drv drvapi.MicroVMDriverClient, conn io.Closer) {
	m.mu.Lock()
	old := m.driverConn
	m.driverName, m.driver, m.driverConn = name, drv, conn
	m.driverSynced, m.healthy, m.maxVMs = false, false, 0
	close(m.driverChanged)
	m.driverChanged = make(chan struct{})
	m.mu.Unlock()
	if old != nil {
		_ = old.Close()
	}
}

// currentDriver returns the driver, which may be nil, and a channel closed when it changes.
func (m *Manager) currentDriver() (drvapi.MicroVMDriverClient, <-chan struct{}) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.driver, m.driverChanged
}

// Healthy reports whether the driver is connected and its watch is alive.
func (m *Manager) Healthy() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.healthy
}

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

func (m *Manager) setDesired(obj any) {
	vm, ok := obj.(*computev1alpha1.MicroVM)
	if !ok {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, gone := m.confirmed[vm.UID]; gone {
		return
	}
	if _, known := m.desired[vm.UID]; !known && vm.Status.Phase == "" {
		m.firstSeen[vm.UID] = time.Now()
	}
	m.desired[vm.UID] = vm
	m.queue.Add(vm.UID)
}

func (m *Manager) deleteDesired(obj any) {
	if tomb, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tomb.Obj
	}
	vm, ok := obj.(*computev1alpha1.MicroVM)
	if !ok {
		return
	}
	m.mu.Lock()
	delete(m.desired, vm.UID)
	delete(m.written, vm.UID)
	delete(m.confirmed, vm.UID)
	delete(m.stopped, vm.UID)
	delete(m.firstSeen, vm.UID)
	m.mu.Unlock()
	m.queue.Add(vm.UID)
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

// stopInBackground stops and removes a guest without holding a worker, since a
// graceful stop can last as long as the MicroVM's grace period. The MicroVM is
// reconciled again once that is done.
func (m *Manager) stopInBackground(ctx context.Context, uid types.UID, timeout time.Duration) error {
	m.mu.Lock()
	if _, busy := m.stopping[uid]; busy {
		m.mu.Unlock()
		return nil
	}
	m.stopping[uid] = struct{}{}
	m.mu.Unlock()
	go func() {
		err := m.stopAndRemove(ctx, uid, timeout)
		m.mu.Lock()
		delete(m.stopping, uid)
		if err == nil {
			m.stopped[uid] = struct{}{}
		}
		m.mu.Unlock()
		if err != nil {
			if !errors.Is(err, errNotSynced) {
				klog.FromContext(ctx).Error(err, "Failed to stop and remove MicroVM guest", "uid", uid)
				m.mu.Lock()
				vm := m.desired[uid]
				m.mu.Unlock()
				if vm != nil {
					m.event(vm, v1.EventTypeWarning, "FailedStop", fmt.Sprintf("Failed to stop and remove the guest: %v", err))
				}
			}
			m.queue.AddRateLimited(uid)
			return
		}
		m.queue.Add(uid)
	}()
	return nil
}

func stopTimeout(vm *computev1alpha1.MicroVM) time.Duration {
	if vm.DeletionGracePeriodSeconds == nil || vm.DeletionTimestamp == nil {
		return minStopTimeout
	}
	// DeletionTimestamp is when the grace period ends.
	if left := time.Until(vm.DeletionTimestamp.Time); left > minStopTimeout {
		return left
	}
	return minStopTimeout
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

func (m *Manager) stopAndRemove(ctx context.Context, uid types.UID, timeout time.Duration) error {
	drv, _ := m.currentDriver()
	if drv == nil {
		return errNotSynced
	}
	sctx, cancel := context.WithTimeout(ctx, timeout+driverCallTimeout)
	defer cancel()
	begin := time.Now()
	_, err := drv.StopVM(sctx, &drvapi.StopVMRequest{Uid: string(uid), TimeoutSeconds: int64(timeout.Seconds())})
	observeDriverCall("StopVM", begin, err)
	if err != nil {
		return fmt.Errorf("StopVM %s: %w", uid, err)
	}
	rctx, cancel2 := context.WithTimeout(ctx, driverCallTimeout)
	defer cancel2()
	begin = time.Now()
	_, err = drv.RemoveVM(rctx, &drvapi.RemoveVMRequest{Uid: string(uid)})
	observeDriverCall("RemoveVM", begin, err)
	if err != nil {
		return fmt.Errorf("RemoveVM %s: %w", uid, err)
	}
	m.mu.Lock()
	delete(m.actual, uid)
	delete(m.startedWhileListing, uid)
	m.mu.Unlock()
	return nil
}

// confirmDelete deletes the object of a Terminating MicroVM whose guest is gone.
// The UID precondition keeps it from deleting a new object with the same name.
func (m *Manager) confirmDelete(ctx context.Context, vm *computev1alpha1.MicroVM) error {
	zero := int64(0)
	err := m.cfg.Client.ComputeV1alpha1().MicroVMs(vm.Namespace).Delete(ctx, vm.Name, metav1.DeleteOptions{
		GracePeriodSeconds: &zero,
		Preconditions:      &metav1.Preconditions{UID: &vm.UID},
	})
	if err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
		return fmt.Errorf("delete %s/%s: %w", vm.Namespace, vm.Name, err)
	}
	m.mu.Lock()
	m.confirmed[vm.UID] = struct{}{}
	delete(m.desired, vm.UID)
	delete(m.written, vm.UID)
	m.mu.Unlock()
	return nil
}

// writtenStatus is the last status the manager wrote for a MicroVM.
type writtenStatus struct {
	// basedOn is the resourceVersion of the object the write was computed from.
	basedOn string
	// status is what was written.
	status computev1alpha1.MicroVMStatus
}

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
