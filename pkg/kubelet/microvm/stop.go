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
	"time"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	drvapi "k8s.io/kubelet/pkg/apis/microvm/v1alpha1"
)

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

