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

// runDriver keeps a list+watch of the driver's VMs, reconnecting with backoff.
func (m *Manager) runDriver(ctx context.Context) {
	logger := klog.FromContext(ctx)
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		err := m.listAndWatch(ctx)
		m.setHealthy(false)
		if ctx.Err() != nil {
			return
		}
		logger.Error(err, "MicroVM driver watch ended, relisting", "backoff", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, maxDriverBackoff)
	}
}

// listAndWatch lists the driver's VMs, then follows its event stream from that
// revision. It returns when the stream fails, the driver changes instance, or the
// driver stays silent for two heartbeat intervals.
func (m *Manager) listAndWatch(ctx context.Context) error {
	cctx, cancel := context.WithTimeout(ctx, driverCallTimeout)
	info, err := m.cfg.Driver.GetInfo(cctx, &drvapi.GetInfoRequest{})
	cancel()
	if err != nil {
		return fmt.Errorf("GetInfo: %w", err)
	}
	heartbeat := time.Duration(info.GetHeartbeatIntervalSeconds()) * time.Second
	m.mu.Lock()
	m.maxVMs = info.GetMaxVms()
	m.mu.Unlock()
	if heartbeat <= 0 {
		heartbeat = defaultHeartbeat
	}

	m.mu.Lock()
	m.startedWhileListing = map[types.UID]*drvapi.VMStatus{}
	m.mu.Unlock()
	cctx, cancel = context.WithTimeout(ctx, driverCallTimeout)
	list, err := m.cfg.Driver.ListVMs(cctx, &drvapi.ListVMsRequest{})
	cancel()
	if err != nil {
		m.mu.Lock()
		m.startedWhileListing = nil
		m.mu.Unlock()
		return fmt.Errorf("ListVMs: %w", err)
	}
	m.replaceActual(list.GetVms())

	wctx, stop := context.WithCancel(ctx)
	defer stop()
	stream, err := m.cfg.Driver.WatchVMs(wctx, &drvapi.WatchVMsRequest{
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
			m.setHealthy(true)
			if r.ev.GetHeartbeat() {
				continue
			}
			m.applyEvent(r.ev)
		}
	}
}

// replaceActual installs a full driver list and requeues every MicroVM whose
// driver state may have changed, including ones that disappeared.
func (m *Manager) replaceActual(vms []*drvapi.VMStatus) {
	next := make(map[types.UID]*drvapi.VMStatus, len(vms))
	for _, st := range vms {
		next[types.UID(st.GetVm().GetUid())] = st
	}
	m.mu.Lock()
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

func (m *Manager) applyEvent(ev *drvapi.VMEvent) {
	uid := types.UID(ev.GetStatus().GetVm().GetUid())
	if uid == "" {
		return
	}
	m.mu.Lock()
	if ev.GetRemoved() {
		delete(m.actual, uid)
	} else {
		m.actual[uid] = ev.GetStatus()
	}
	m.mu.Unlock()
	m.queue.Add(uid)
}

func (m *Manager) setHealthy(h bool) {
	m.mu.Lock()
	m.healthy = h
	m.mu.Unlock()
}
