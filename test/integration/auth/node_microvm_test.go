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

package auth

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	clientset "k8s.io/client-go/kubernetes"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
	kubeapiservertesting "k8s.io/kubernetes/cmd/kube-apiserver/app/testing"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/test/integration/framework"
)

// TestNodeAuthorizerMicroVM checks that a node can watch only the MicroVMs assigned to it,
// report their status and confirm their deletion, and that deleting a bound MicroVM waits
// for its node. It runs with NodeRestriction and without it, since the Node authorizer
// alone must keep a node away from other nodes' MicroVMs.
func TestNodeAuthorizerMicroVM(t *testing.T) {
	for _, nodeRestriction := range []bool{true, false} {
		t.Run(fmt.Sprintf("NodeRestriction=%v", nodeRestriction), func(t *testing.T) {
			testNodeAuthorizerMicroVM(t, nodeRestriction)
		})
	}
}

func testNodeAuthorizerMicroVM(t *testing.T, nodeRestriction bool) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.MicroVM, true)

	const (
		tokenMaster = "master-token"
		tokenNode1  = "node1-token"
	)
	tokenFile, err := os.CreateTemp("", "tokens")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(tokenFile.Name())
	tokenFile.WriteString(strings.Join([]string{
		fmt.Sprintf(`%s,admin,uid1,"system:masters"`, tokenMaster),
		fmt.Sprintf(`%s,system:node:node1,uid3,"system:nodes"`, tokenNode1),
	}, "\n"))
	tokenFile.Close()

	flags := []string{
		"--runtime-config=api/all=true",
		"--authorization-mode", "Node,RBAC",
		"--token-auth-file", tokenFile.Name(),
	}
	if nodeRestriction {
		flags = append(flags, "--enable-admission-plugins", "NodeRestriction",
			"--disable-admission-plugins", "ServiceAccount,TaintNodesByCondition")
	} else {
		flags = append(flags, "--disable-admission-plugins", "NodeRestriction,ServiceAccount,TaintNodesByCondition")
	}
	server := kubeapiservertesting.StartTestServerOrDie(t, nil, flags, framework.SharedEtcd())
	defer server.TearDownFn()

	ctx := context.Background()
	superuser, _ := clientsetForToken(tokenMaster, server.ClientConfig)
	node1, _ := clientsetForToken(tokenNode1, server.ClientConfig)

	if _, err := superuser.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ns"}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	newVM := func(name, node string) *computev1alpha1.MicroVM {
		return &computev1alpha1.MicroVM{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: computev1alpha1.MicroVMSpec{
				NodeName:   node,
				Resources:  computev1alpha1.MicroVMResources{VCPUCount: 1, Memory: resource.MustParse("256Mi")},
				BootSource: computev1alpha1.MicroVMBootSource{Snapshot: &computev1alpha1.MicroVMSnapshotSource{Name: "golden"}},
			},
		}
	}
	for _, vm := range []*computev1alpha1.MicroVM{newVM("vm1", "node1"), newVM("vm2", "node2"), newVM("vm3", "")} {
		if _, err := superuser.ComputeV1alpha1().MicroVMs("ns").Create(ctx, vm, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	vms := node1.ComputeV1alpha1().MicroVMs("ns")
	own := metav1.ListOptions{FieldSelector: "spec.nodeName=node1"}
	running := []byte(`{"status":{"phase":"Running"}}`)
	patchStatus := func(name string) func() error {
		return func() error {
			_, err := vms.Patch(ctx, name, types.MergePatchType, running, metav1.PatchOptions{}, "status")
			return err
		}
	}

	// Reading: only list/watch of its own MicroVMs.
	expectAllowed(t, func() error {
		list, err := vms.List(ctx, own)
		if err == nil && (len(list.Items) != 1 || list.Items[0].Name != "vm1") {
			return fmt.Errorf("node1 listed %d MicroVMs, want only vm1", len(list.Items))
		}
		return err
	})
	expectAllowed(t, func() error {
		w, err := vms.Watch(ctx, own)
		if err == nil {
			w.Stop()
		}
		return err
	})
	expectForbidden(t, func() error { _, err := vms.List(ctx, metav1.ListOptions{}); return err })
	expectForbidden(t, func() error {
		_, err := vms.List(ctx, metav1.ListOptions{FieldSelector: "spec.nodeName=node2"})
		return err
	})
	expectForbidden(t, func() error { _, err := vms.Get(ctx, "vm1", metav1.GetOptions{}); return err })

	// Writing: only the status of its own MicroVMs.
	expectAllowed(t, patchStatus("vm1"))
	expectForbidden(t, patchStatus("vm2"))
	expectForbidden(t, patchStatus("vm3"))
	expectForbidden(t, func() error { _, err := vms.Create(ctx, newVM("vm4", "node1"), metav1.CreateOptions{}); return err })
	expectForbidden(t, func() error {
		_, err := vms.Patch(ctx, "vm1", types.MergePatchType, []byte(`{"spec":{"resources":{"vcpuCount":2}}}`), metav1.PatchOptions{})
		return err
	})

	got, err := superuser.ComputeV1alpha1().MicroVMs("ns").Get(ctx, "vm1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != computev1alpha1.MicroVMRunning {
		t.Errorf("vm1 phase = %q, want Running", got.Status.Phase)
	}
	checkUntouchedStatus(t, ctx, superuser)
	// The node's watch sees only its own MicroVMs.
	w, err := vms.Watch(ctx, own)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Stop()

	// Deleting a bound MicroVM leaves it Terminating until its node confirms.
	admin := superuser.ComputeV1alpha1().MicroVMs("ns")
	if err := admin.Delete(ctx, "vm1", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := admin.Delete(ctx, "vm2", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	terminating, err := admin.Get(ctx, "vm1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("bound MicroVM vanished before its node confirmed: %v", err)
	}
	if terminating.DeletionTimestamp == nil {
		t.Fatal("bound MicroVM is not Terminating after delete")
	}
	timeout := time.After(wait.ForeverTestTimeout)
	for sawDeletion := false; !sawDeletion; {
		select {
		case ev := <-w.ResultChan():
			vm, ok := ev.Object.(*computev1alpha1.MicroVM)
			if !ok {
				t.Fatalf("unexpected watch event %v", ev)
			}
			if vm.Name != "vm1" {
				t.Fatalf("node1 watch delivered %s, which is assigned to %q", vm.Name, vm.Spec.NodeName)
			}
			sawDeletion = vm.DeletionTimestamp != nil
		case <-timeout:
			t.Fatal("node1 watch did not deliver vm1's deletion")
		}
	}
	zero := int64(0)
	expectForbidden(t, func() error {
		return vms.Delete(ctx, "vm2", metav1.DeleteOptions{GracePeriodSeconds: &zero})
	})
	expectAllowed(t, func() error {
		return vms.Delete(ctx, "vm1", metav1.DeleteOptions{GracePeriodSeconds: &zero, Preconditions: &metav1.Preconditions{UID: &terminating.UID}})
	})
	if _, err := admin.Get(ctx, "vm1", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("vm1 still exists after its node confirmed deletion: %v", err)
	}

	// An unbound MicroVM has no guest and goes away at once.
	if err := admin.Delete(ctx, "vm3", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Get(ctx, "vm3", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("unbound vm3 was not deleted at once: %v", err)
	}
}

// TestNodeAuthorizerMicroVMAPIDisabled checks that kube-apiserver becomes ready with the
// MicroVM feature gate enabled but the compute.k8s.io API not served: the Node authorizer
// must not wait for an informer on a resource that is not served.
func TestNodeAuthorizerMicroVMAPIDisabled(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.MicroVM, true)
	server := kubeapiservertesting.StartTestServerOrDie(t, nil, []string{"--authorization-mode", "Node,RBAC"}, framework.SharedEtcd())
	defer server.TearDownFn()
	client := clientset.NewForConfigOrDie(server.ClientConfig)
	ctx := testContext(t)
	var body []byte
	if err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, wait.ForeverTestTimeout, true, func(ctx context.Context) (bool, error) {
		var err error
		body, err = client.CoreV1().RESTClient().Get().AbsPath("/readyz").DoRaw(ctx)
		return err == nil, nil
	}); err != nil {
		t.Fatalf("kube-apiserver did not become ready: %s", body)
	}
}

func checkUntouchedStatus(t *testing.T, ctx context.Context, superuser clientset.Interface) {
	for _, name := range []string{"vm2", "vm3"} {
		got, err := superuser.ComputeV1alpha1().MicroVMs("ns").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got.Status.Phase != "" {
			t.Errorf("%s phase = %q, want unset", name, got.Status.Phase)
		}
	}
}
