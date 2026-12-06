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
	"errors"
	"io"
	"sync"
	"time"

	"golang.org/x/time/rate"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/workqueue"
	drvapi "k8s.io/kubelet/pkg/apis/microvm/v1alpha1"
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
)

const (
	// ReasonGuestLost is the reason of a MicroVM that failed because its driver no
	// longer has the guest that ran, for example after the node restarted without a
	// graceful shutdown.
	ReasonGuestLost  = "GuestLost"
	guestLostMessage = "The MicroVM driver no longer has the guest, for example because the node restarted."
)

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


// writtenStatus is the last status the manager wrote for a MicroVM.
type writtenStatus struct {
	// basedOn is the resourceVersion of the object the write was computed from.
	basedOn string
	// status is what was written.
	status computev1alpha1.MicroVMStatus
}

