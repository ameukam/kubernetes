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

// Package testing provides an in-memory MicroVM driver for tests.
package testing

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	drvapi "k8s.io/kubelet/pkg/apis/microvm/v1alpha1"
)

// Driver is an in-memory MicroVM driver served over a real unix socket. Set its
// exported fields before serving it.
type Driver struct {
	drvapi.UnimplementedMicroVMDriverServer

	// Heartbeat is the announced heartbeat interval; the driver sends one every half interval.
	Heartbeat time.Duration
	// Addresses are reported for every guest that starts; empty means none.
	Addresses []string
	// MaxVMs is announced by GetInfo and enforced by RunVM; 0 means no limit.
	MaxVMs int64
	// RunErr, if set, is returned by every RunVM call.
	RunErr error
	// StopDelay is how long each StopVM call takes.
	StopDelay time.Duration
	// ListDelay is how long each ListVMs call takes after reading the VMs.
	ListDelay time.Duration
	// RunReportsRunning makes RunVM return the guest already running, as a driver
	// that restores snapshots before it answers may, rather than just created.
	RunReportsRunning bool

	mu       sync.Mutex
	instance string
	rev      uint64
	log      []*drvapi.VMEvent
	vms      map[string]*drvapi.VMStatus
	args     map[string]*drvapi.RunVMRequest
	notify   chan struct{}
	silent   bool

	runCalls, stopCalls, removeCalls, lists int
}

// NewDriver returns a driver that reports one IPv4 and one IPv6 address per guest.
func NewDriver() *Driver {
	return &Driver{
		Heartbeat: time.Second,
		Addresses: []string{"10.244.1.7", "fd00:10:244:1::7"},
		instance:  "instance-1",
		vms:       map[string]*drvapi.VMStatus{},
		args:      map[string]*drvapi.RunVMRequest{},
		notify:    make(chan struct{}),
	}
}

// Listen serves the driver on a unix socket until the test ends and returns the socket path.
func (d *Driver) Listen(t testing.TB) string {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "driver.sock")
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	drvapi.RegisterMicroVMDriverServer(srv, d)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return sock
}

// Serve serves the driver on a unix socket until the test ends and returns a client for it.
func (d *Driver) Serve(t testing.TB) drvapi.MicroVMDriverClient {
	t.Helper()
	conn, err := grpc.NewClient("unix://"+d.Listen(t), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return drvapi.NewMicroVMDriverClient(conn)
}

// emitLocked records an event and wakes watchers. d.mu must be held.
func (d *Driver) emitLocked(st *drvapi.VMStatus, removed bool) {
	d.rev++
	d.log = append(d.log, &drvapi.VMEvent{Revision: d.rev, Status: proto.Clone(st).(*drvapi.VMStatus), Removed: removed})
	close(d.notify)
	d.notify = make(chan struct{})
}

// Restart simulates a driver restart that re-adopts its VMs but loses its history.
func (d *Driver) Restart() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.restartLocked()
}

// Reboot restarts the driver without its guests, as after a node restart that they
// did not survive.
func (d *Driver) Reboot() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.vms = map[string]*drvapi.VMStatus{}
	d.args = map[string]*drvapi.RunVMRequest{}
	d.restartLocked()
}

// Lists returns how many times ListVMs read the VMs.
func (d *Driver) Lists() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.lists
}

func (d *Driver) restartLocked() {
	d.instance = fmt.Sprintf("instance-%d", time.Now().UnixNano())
	d.log = nil
	close(d.notify)
	d.notify = make(chan struct{})
}

// SetState reports a new state for a guest, as a driver does when the guest fails or stops.
func (d *Driver) SetState(uid string, state drvapi.VMState, reason string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	st := proto.Clone(d.vms[uid]).(*drvapi.VMStatus)
	st.State, st.Reason, st.Ready = state, reason, false
	d.vms[uid] = st
	d.emitLocked(st, false)
}

// SetSilent stops or resumes heartbeats.
func (d *Driver) SetSilent(silent bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.silent = silent
}

// Counts returns how many times RunVM, StopVM and RemoveVM were called.
func (d *Driver) Counts() (run, stop, remove int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.runCalls, d.stopCalls, d.removeCalls
}

// Has reports whether the driver holds a VM with this UID.
func (d *Driver) Has(uid string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.vms[uid]
	return ok
}

// Adopt pretends the driver already runs a guest, as after a kubelet restart.
func (d *Driver) Adopt(uid string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.vms[uid] = &drvapi.VMStatus{Vm: &drvapi.VMRef{Uid: uid}, State: drvapi.VMState_RUNNING, Ready: true}
}

func (d *Driver) GetInfo(context.Context, *drvapi.GetInfoRequest) (*drvapi.GetInfoResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return &drvapi.GetInfoResponse{
		Name:                     "fake.microvm.example.com",
		BootSources:              []drvapi.BootSourceType{drvapi.BootSourceType_SNAPSHOT, drvapi.BootSourceType_KERNEL},
		InstanceId:               d.instance,
		HeartbeatIntervalSeconds: int64(d.Heartbeat / time.Second),
		MaxVms:                   d.MaxVMs,
	}, nil
}

func (d *Driver) RunVM(_ context.Context, req *drvapi.RunVMRequest) (*drvapi.RunVMResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.runCalls++
	if d.RunErr != nil {
		return nil, d.RunErr
	}
	uid := req.GetVm().GetUid()
	if prev, ok := d.args[uid]; ok {
		if !proto.Equal(prev, req) {
			return nil, status.Error(codes.AlreadyExists, "different arguments for an existing VM")
		}
		return &drvapi.RunVMResponse{Status: d.vms[uid]}, nil
	}
	if d.MaxVMs > 0 && int64(len(d.vms)) >= d.MaxVMs {
		return nil, status.Error(codes.ResourceExhausted, "the driver is full")
	}
	d.args[uid] = req
	created := &drvapi.VMStatus{Vm: req.GetVm(), State: drvapi.VMState_CREATED, ObservedGeneration: req.GetGeneration()}
	d.vms[uid] = created
	d.emitLocked(created, false)
	running := &drvapi.VMStatus{
		Vm: req.GetVm(), State: drvapi.VMState_RUNNING, Ready: true,
		Addresses: d.Addresses, ObservedGeneration: req.GetGeneration(),
	}
	d.vms[uid] = running
	d.emitLocked(running, false)
	if d.RunReportsRunning {
		return &drvapi.RunVMResponse{Status: running}, nil
	}
	return &drvapi.RunVMResponse{Status: created}, nil
}

func (d *Driver) StopVM(ctx context.Context, req *drvapi.StopVMRequest) (*drvapi.StopVMResponse, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(d.StopDelay):
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.stopCalls++
	if st, ok := d.vms[req.GetUid()]; ok {
		stopped := proto.Clone(st).(*drvapi.VMStatus)
		stopped.State, stopped.Ready = drvapi.VMState_STOPPED, false
		d.vms[req.GetUid()] = stopped
		d.emitLocked(stopped, false)
	}
	return &drvapi.StopVMResponse{}, nil
}

func (d *Driver) RemoveVM(_ context.Context, req *drvapi.RemoveVMRequest) (*drvapi.RemoveVMResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.removeCalls++
	if st, ok := d.vms[req.GetUid()]; ok {
		delete(d.vms, req.GetUid())
		delete(d.args, req.GetUid())
		d.emitLocked(st, true)
	}
	return &drvapi.RemoveVMResponse{}, nil
}

func (d *Driver) ListVMs(ctx context.Context, _ *drvapi.ListVMsRequest) (*drvapi.ListVMsResponse, error) {
	d.mu.Lock()
	d.lists++
	resp := &drvapi.ListVMsResponse{Revision: d.rev, InstanceId: d.instance}
	for _, st := range d.vms {
		resp.Vms = append(resp.Vms, proto.Clone(st).(*drvapi.VMStatus))
	}
	d.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-time.After(d.ListDelay):
	}
	return resp, nil
}

func (d *Driver) WatchVMs(req *drvapi.WatchVMsRequest, stream grpc.ServerStreamingServer[drvapi.VMEvent]) error {
	next := req.GetFromRevision()
	for {
		d.mu.Lock()
		if req.GetInstanceId() != d.instance {
			d.mu.Unlock()
			return status.Error(codes.FailedPrecondition, "driver instance changed")
		}
		var pending []*drvapi.VMEvent
		for _, ev := range d.log {
			if ev.GetRevision() > next {
				pending = append(pending, ev)
			}
		}
		wake, silent, hb := d.notify, d.silent, d.Heartbeat
		d.mu.Unlock()
		for _, ev := range pending {
			if err := stream.Send(ev); err != nil {
				return err
			}
			next = ev.GetRevision()
		}
		select {
		case <-stream.Context().Done():
			return nil
		case <-wake:
		case <-time.After(hb / 2):
			if !silent {
				if err := stream.Send(&drvapi.VMEvent{Heartbeat: true}); err != nil {
					return err
				}
			}
		}
	}
}
