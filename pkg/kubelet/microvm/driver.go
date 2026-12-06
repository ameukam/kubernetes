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
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	drvapi "k8s.io/kubelet/pkg/apis/microvm/v1alpha1"
)

// runDriver keeps a list+watch of the current driver's VMs, reconnecting with
// backoff, and switches over when the driver changes.
func (m *Manager) runDriver(ctx context.Context) {
	logger := klog.FromContext(ctx)
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		drv, changed := m.currentDriver()
		if drv == nil {
			select {
			case <-ctx.Done():
			case <-changed:
			}
			continue
		}
		wctx, cancel := context.WithCancel(ctx)
		go func() {
			select {
			case <-changed:
			case <-wctx.Done():
			}
			cancel()
		}()
		err := m.listAndWatch(wctx, drv)
		cancel()
		if ctx.Err() != nil {
			return
		}
		select {
		case <-changed:
			backoff = 100 * time.Millisecond
			continue
		default:
		}
		m.setHealthy(drv, false)
		logger.Error(err, "MicroVM driver watch ended, relisting", "backoff", backoff)
		select {
		case <-ctx.Done():
			return
		case <-changed:
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, maxDriverBackoff)
	}
}

// listAndWatch lists the driver's VMs, then follows its event stream from that
// revision. It returns when the stream fails, the driver changes instance, or the
// driver stays silent for two heartbeat intervals.
func (m *Manager) listAndWatch(ctx context.Context, drv drvapi.MicroVMDriverClient) error {
	cctx, cancel := context.WithTimeout(ctx, driverCallTimeout)
	begin := time.Now()
	info, err := drv.GetInfo(cctx, &drvapi.GetInfoRequest{})
	observeDriverCall("GetInfo", begin, err)
	cancel()
	if err != nil {
		return fmt.Errorf("GetInfo: %w", err)
	}
	heartbeat := time.Duration(info.GetHeartbeatIntervalSeconds()) * time.Second
	m.mu.Lock()
	if m.driver == drv {
		m.maxVMs = info.GetMaxVms()
	}
	m.mu.Unlock()
	if heartbeat <= 0 {
		heartbeat = defaultHeartbeat
	}

	m.mu.Lock()
	m.startedWhileListing = map[types.UID]*drvapi.VMStatus{}
	m.mu.Unlock()
	cctx, cancel = context.WithTimeout(ctx, driverCallTimeout)
	begin = time.Now()
	list, err := drv.ListVMs(cctx, &drvapi.ListVMsRequest{})
	observeDriverCall("ListVMs", begin, err)
	cancel()
	if err != nil {
		m.mu.Lock()
		m.startedWhileListing = nil
		m.mu.Unlock()
		return fmt.Errorf("ListVMs: %w", err)
	}
	m.replaceActual(drv, list.GetVms())

	wctx, stop := context.WithCancel(ctx)
	defer stop()
	stream, err := drv.WatchVMs(wctx, &drvapi.WatchVMsRequest{
		FromRevision: list.GetRevision(),
		InstanceId:   list.GetInstanceId(),
	})
	if err != nil {
		return fmt.Errorf("WatchVMs: %w", err)
	}
	// Healthy means the driver has been heard from on this stream, not just reached.

	type result struct {
		ev  *drvapi.VMEvent
		err error
	}
	events := make(chan result, 64)
	go func() {
		for {
			ev, err := stream.Recv()
			select {
			case events <- result{ev, err}:
			case <-wctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()

	silence := 2 * heartbeat
	timer := time.NewTimer(silence)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			return fmt.Errorf("driver silent for %s", silence)
		case r := <-events:
			if r.err != nil {
				switch status.Code(r.err) {
				case codes.OutOfRange, codes.FailedPrecondition:
					return fmt.Errorf("driver history lost: %w", r.err)
				default:
					return fmt.Errorf("WatchVMs: %w", r.err)
				}
			}
			timer.Reset(silence)
			if r.ev.GetHeartbeat() {
				m.setHealthy(drv, true)
				continue
			}
			m.applyEvent(drv, r.ev)
		}
	}
}

// replaceActual installs a full driver list and requeues every MicroVM whose
// driver state may have changed, including ones that disappeared. A list from a
// driver that has since been replaced is dropped.
func (m *Manager) replaceActual(drv drvapi.MicroVMDriverClient, vms []*drvapi.VMStatus) {
	next := make(map[types.UID]*drvapi.VMStatus, len(vms))
	for _, st := range vms {
		next[types.UID(st.GetVm().GetUid())] = st
	}
	m.mu.Lock()
	if m.driver != drv {
		m.mu.Unlock()
		return
	}
	// The watch from the list's revision settles the guests started meanwhile.
	for uid, st := range m.startedWhileListing {
		if _, ok := next[uid]; !ok {
			next[uid] = st
		}
	}
	m.startedWhileListing = nil
	changed := make([]types.UID, 0, len(next)+len(m.actual)+len(m.desired))
	for uid := range m.actual {
		changed = append(changed, uid)
	}
	for uid := range next {
		changed = append(changed, uid)
	}
	for uid := range m.desired {
		changed = append(changed, uid)
	}
	m.actual = next
	m.driverSynced = true
	m.mu.Unlock()
	for _, uid := range changed {
		m.queue.Add(uid)
	}
}

// applyEvent records one driver event. Hearing from the driver also makes it healthy.
func (m *Manager) applyEvent(drv drvapi.MicroVMDriverClient, ev *drvapi.VMEvent) {
	uid := types.UID(ev.GetStatus().GetVm().GetUid())
	m.mu.Lock()
	if m.driver != drv {
		m.mu.Unlock()
		return
	}
	m.healthy = true
	if uid == "" {
		m.mu.Unlock()
		return
	}
	if ev.GetRemoved() {
		delete(m.actual, uid)
	} else {
		m.actual[uid] = ev.GetStatus()
	}
	m.mu.Unlock()
	m.queue.Add(uid)
}

// setHealthy records drv's health, unless drv has been replaced.
func (m *Manager) setHealthy(drv drvapi.MicroVMDriverClient, h bool) {
	m.mu.Lock()
	if m.driver == drv {
		m.healthy = h
	}
	m.mu.Unlock()
}
