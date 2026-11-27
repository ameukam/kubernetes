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
	"sync"
	"time"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	drvapi "k8s.io/kubelet/pkg/apis/microvm/v1alpha1"
)

const (
	// ReasonNodeShutdown is the reason of a MicroVM stopped because its node shut down.
	ReasonNodeShutdown  = "NodeShutdown"
	nodeShutdownMessage = "The MicroVM was stopped because the node is shutting down."
	// shutdownStatusReserve is the part of the shutdown grace period kept for writing
	// status after the guests have stopped.
	shutdownStatusReserve = 2 * time.Second
)

func (m *Manager) shuttingDown() bool {
	return m.cfg.ShuttingDown != nil && m.cfg.ShuttingDown()
}

// Shutdown stops every guest of the node in parallel within gracePeriod and marks its
// MicroVM Failed with reason NodeShutdown, as the kubelet does for Pods when the node
// shuts down; like such a Pod, the MicroVM is not started again afterwards. It is a
// node shutdown hook.
func (m *Manager) Shutdown(ctx context.Context, gracePeriod time.Duration) {
	logger := klog.FromContext(ctx)
	drv, _ := m.currentDriver()
	if drv == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, gracePeriod)
	defer cancel()
	stop := max(gracePeriod-shutdownStatusReserve, minStopTimeout)

	m.mu.Lock()
	uids := make([]types.UID, 0, len(m.actual))
	for uid := range m.actual {
		uids = append(uids, uid)
	}
	m.mu.Unlock()
	logger.Info("Stopping MicroVMs for node shutdown", "count", len(uids), "gracePeriod", gracePeriod)

	var wg sync.WaitGroup
	for _, uid := range uids {
		wg.Go(func() {
			begin := time.Now()
			_, err := drv.StopVM(ctx, &drvapi.StopVMRequest{Uid: string(uid), TimeoutSeconds: int64(stop.Seconds())})
			observeDriverCall("StopVM", begin, err)
			if err != nil {
				logger.Error(err, "Failed to stop a MicroVM for node shutdown", "uid", uid)
				return
			}
			m.mu.Lock()
			vm := m.desired[uid]
			m.mu.Unlock()
			if vm == nil || vm.Status.Phase == computev1alpha1.MicroVMFailed {
				return // an orphan has no object, and a failure keeps its first reason
			}
			if err := m.writeStatus(ctx, vm, failedStatus(vm, ReasonNodeShutdown, nodeShutdownMessage)); err != nil {
				logger.Error(err, "Failed to report a MicroVM stopped for node shutdown", "uid", uid)
			}
		})
	}
	wg.Wait()
}
