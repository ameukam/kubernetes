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

package testing

import (
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	drvapi "k8s.io/kubelet/pkg/apis/microvm/v1alpha1"
)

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

