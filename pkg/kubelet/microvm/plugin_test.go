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
	"strings"
	"testing"
	"time"

	v1 "k8s.io/api/core/v1"
	drvapi "k8s.io/kubelet/pkg/apis/microvm/v1alpha1"
	microvmtesting "k8s.io/kubernetes/pkg/kubelet/microvm/testing"
)

// TestDriverRegistration registers a driver the way the plugin manager does, then
// deregisters and re-registers it, and checks the node condition at each step.
func TestDriverRegistration(t *testing.T) {
	h := start(t, nil, Config{}, newVM("a", 1))
	d := microvmtesting.NewDriver()
	sock := d.Listen(t)
	reg := h.mgr.RegistrationHandler()
	versions := []string{drvapi.MicroVMDriverService}

	now := time.Unix(1000, 0)
	setCondition := h.mgr.NodeCondition(func() time.Time { return now })
	node := &v1.Node{}
	expectCondition := func(status v1.ConditionStatus, reason string, transition time.Time) {
		t.Helper()
		if err := setCondition(h.ctx, node); err != nil {
			t.Fatal(err)
		}
		if len(node.Status.Conditions) != 1 {
			t.Fatalf("got %d conditions, want 1", len(node.Status.Conditions))
		}
		c := node.Status.Conditions[0]
		if c.Type != NodeDriverReady || c.Status != status || c.Reason != reason ||
			!c.LastTransitionTime.Time.Equal(transition) || !c.LastHeartbeatTime.Time.Equal(now) {
			t.Errorf("got condition %+v, want %s %s %s transitioned at %v", c, NodeDriverReady, status, reason, transition)
		}
	}

	expectCondition(v1.ConditionFalse, "NoDriver", now)
	for _, tc := range []struct {
		what, name, endpoint string
		versions             []string
	}{
		{"empty name", "", sock, versions},
		{"empty endpoint", "fc", "", versions},
		{"relative endpoint", "fc", "driver.sock", versions},
		{"unclean endpoint", "fc", "/var/lib/../driver.sock", versions},
		{"percent-encoded traversal", "fc", "/var/lib/%2e%2e/driver.sock", versions},
		{"query in endpoint", "fc", "/var/lib/driver.sock?x=1", versions},
		{"overlong endpoint", "fc", "/" + strings.Repeat("a", unixPathMax), versions},
		{"wrong service version", "fc", sock, []string{"v1beta1.Other"}},
	} {
		if err := reg.ValidatePlugin(h.ctx, tc.name, tc.endpoint, tc.versions); err == nil {
			t.Errorf("ValidatePlugin accepted %s (%q, %q)", tc.what, tc.name, tc.endpoint)
		}
	}
	if err := reg.ValidatePlugin(h.ctx, "fc", sock, versions); err != nil {
		t.Fatal(err)
	}
	if err := reg.RegisterPlugin(h.ctx, "fc", sock, versions, nil); err != nil {
		t.Fatal(err)
	}
	h.eventually("a running", func() bool { return running(h.get("a")) })
	h.eventually("driver healthy", h.mgr.Healthy)
	now = now.Add(time.Minute)
	expectCondition(v1.ConditionTrue, "DriverReady", now)

	if err := reg.ValidatePlugin(h.ctx, "other", sock, versions); err == nil {
		t.Error("a second driver was accepted")
	}
	reg.DeRegisterPlugin(h.ctx, "other", sock)
	if !h.mgr.Healthy() {
		t.Error("deregistering an unknown driver affected the registered one")
	}

	d.SetSilent(true)
	h.eventually("unhealthy after two silent heartbeat intervals", func() bool { return !h.mgr.Healthy() })
	now = now.Add(time.Minute)
	expectCondition(v1.ConditionFalse, "DriverNotReady", now)
	d.SetSilent(false)

	reg.DeRegisterPlugin(h.ctx, "fc", sock)
	before := now
	now = now.Add(time.Minute)
	expectCondition(v1.ConditionFalse, "NoDriver", before)

	// A driver that registers again keeps its guest: it is adopted, not run twice.
	if err := reg.RegisterPlugin(h.ctx, "fc", sock, versions, nil); err != nil {
		t.Fatal(err)
	}
	h.eventually("driver healthy again", h.mgr.Healthy)
	if run, _, _ := d.Counts(); run != 1 {
		t.Errorf("RunVM called %d times, want 1", run)
	}
	if n := h.statusPatches()["a"]; n != 1 {
		t.Errorf("got %d status writes for a, want 1", n)
	}
}
