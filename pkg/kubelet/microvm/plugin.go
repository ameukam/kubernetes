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
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	drvapi "k8s.io/kubelet/pkg/apis/microvm/v1alpha1"
	"k8s.io/kubernetes/pkg/kubelet/pluginmanager/cache"
)

// NodeDriverReady is the node condition that reports whether the node's MicroVM
// driver is registered and responding.
const NodeDriverReady v1.NodeConditionType = "MicroVMDriverReady"

// RegistrationHandler returns the plugin manager handler through which the
// node's MicroVM driver registers. A node runs one driver.
func (m *Manager) RegistrationHandler() cache.PluginHandler {
	return &registrationHandler{m: m}
}

type registrationHandler struct {
	m *Manager
}

func (h *registrationHandler) ValidatePlugin(_ context.Context, name, _ string, versions []string) error {
	if !slices.Contains(versions, drvapi.MicroVMDriverService) {
		return fmt.Errorf("MicroVM driver %q supports %v, the kubelet needs %s", name, versions, drvapi.MicroVMDriverService)
	}
	h.m.mu.Lock()
	current := h.m.driverName
	h.m.mu.Unlock()
	if current != "" && current != name {
		return fmt.Errorf("MicroVM driver %q is already registered on this node, %q cannot register too", current, name)
	}
	return nil
}

func (h *registrationHandler) RegisterPlugin(ctx context.Context, name, endpoint string, _ []string, _ *time.Duration) error {
	conn, err := grpc.NewClient("unix:"+endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("connect to MicroVM driver %q at %s: %w", name, endpoint, err)
	}
	h.m.setDriver(name, drvapi.NewMicroVMDriverClient(conn), conn)
	klog.FromContext(ctx).Info("Registered MicroVM driver", "driver", name, "endpoint", endpoint)
	return nil
}

func (h *registrationHandler) DeRegisterPlugin(ctx context.Context, name, endpoint string) {
	h.m.mu.Lock()
	current := h.m.driverName
	h.m.mu.Unlock()
	if current != name {
		return
	}
	h.m.setDriver("", nil, nil)
	klog.FromContext(ctx).Info("Deregistered MicroVM driver", "driver", name, "endpoint", endpoint)
}

// NodeCondition returns a node status setter for the MicroVMDriverReady condition.
func (m *Manager) NodeCondition(now func() time.Time) func(context.Context, *v1.Node) error {
	return func(_ context.Context, node *v1.Node) error {
		m.mu.Lock()
		name, healthy, registered := m.driverName, m.healthy, m.driver != nil
		m.mu.Unlock()

		want := v1.NodeCondition{Type: NodeDriverReady, Status: v1.ConditionFalse}
		switch {
		case healthy:
			want.Status, want.Reason, want.Message = v1.ConditionTrue, "DriverReady", fmt.Sprintf("MicroVM driver %q is ready", name)
		case registered:
			want.Reason, want.Message = "DriverNotReady", fmt.Sprintf("MicroVM driver %q is not responding", name)
		default:
			want.Reason, want.Message = "NoDriver", "no MicroVM driver is registered"
		}

		ts := metav1.NewTime(now())
		for i := range node.Status.Conditions {
			c := &node.Status.Conditions[i]
			if c.Type != NodeDriverReady {
				continue
			}
			if c.Status != want.Status {
				c.LastTransitionTime = ts
			}
			c.Status, c.Reason, c.Message, c.LastHeartbeatTime = want.Status, want.Reason, want.Message, ts
			return nil
		}
		want.LastHeartbeatTime, want.LastTransitionTime = ts, ts
		node.Status.Conditions = append(node.Status.Conditions, want)
		return nil
	}
}
