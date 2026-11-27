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

package node

import (
	"context"
	"errors"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	computev1alpha1 "k8s.io/api/compute/v1alpha1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/kubernetes/pkg/features"
	"k8s.io/kubernetes/test/e2e/framework"
	e2enode "k8s.io/kubernetes/test/e2e/framework/node"
	"k8s.io/utils/ptr"
)

// microVMDriverReady is the condition the kubelet reports on its node to say whether
// a MicroVM driver is registered and responding.
const microVMDriverReady v1.NodeConditionType = "MicroVMDriverReady"

var _ = SIGDescribe("MicroVM", framework.WithFeatureGate(features.MicroVM), func() {
	f := framework.NewDefaultFramework("microvm")

	newMicroVM := func(name, nodeName string) *computev1alpha1.MicroVM {
		return &computev1alpha1.MicroVM{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: computev1alpha1.MicroVMSpec{
				NodeName:   nodeName,
				Resources:  computev1alpha1.MicroVMResources{VCPUCount: 1, Memory: resource.MustParse("256Mi")},
				BootSource: computev1alpha1.MicroVMBootSource{Snapshot: &computev1alpha1.MicroVMSnapshotSource{Name: "golden"}},
			},
		}
	}

	ginkgo.It("should store a MicroVM and its status, and delete it at once while it has no node", func(ctx context.Context) {
		vms := f.ClientSet.ComputeV1alpha1().MicroVMs(f.Namespace.Name)

		ginkgo.By("creating a MicroVM with a status")
		vm := newMicroVM("unbound", "")
		vm.Status.Phase = computev1alpha1.MicroVMRunning
		created, err := vms.Create(ctx, vm, metav1.CreateOptions{})
		framework.ExpectNoError(err)
		gomega.Expect(created.Status.Phase).To(gomega.BeEmpty(), "only the status subresource sets status")

		ginkgo.By("writing its status")
		created.Status = computev1alpha1.MicroVMStatus{
			Phase:              computev1alpha1.MicroVMRunning,
			ObservedGeneration: &created.Generation,
			Addresses:          []computev1alpha1.MicroVMAddress{{IP: "192.0.2.10"}},
			Conditions: []metav1.Condition{{
				Type: computev1alpha1.MicroVMConditionReady, Status: metav1.ConditionTrue, Reason: "GuestReady",
				ObservedGeneration: created.Generation, LastTransitionTime: metav1.Now(),
			}},
		}
		updated, err := vms.UpdateStatus(ctx, created, metav1.UpdateOptions{})
		framework.ExpectNoError(err)
		gomega.Expect(meta.IsStatusConditionTrue(updated.Status.Conditions, computev1alpha1.MicroVMConditionReady)).To(gomega.BeTrueBecause("the Ready condition was written"))

		ginkgo.By("listing the MicroVMs bound to no node")
		list, err := vms.List(ctx, metav1.ListOptions{FieldSelector: fields.OneTermEqualSelector("spec.nodeName", "").String()})
		framework.ExpectNoError(err)
		gomega.Expect(list.Items).To(gomega.ConsistOf(gomega.HaveField("Name", created.Name)))

		ginkgo.By("deleting it")
		framework.ExpectNoError(vms.Delete(ctx, created.Name, metav1.DeleteOptions{}))
		_, err = vms.Get(ctx, created.Name, metav1.GetOptions{})
		gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrueBecause("no node has to confirm the deletion"))
	})

	ginkgo.It("should delete the MicroVMs of a node that does not exist", func(ctx context.Context) {
		vms := f.ClientSet.ComputeV1alpha1().MicroVMs(f.Namespace.Name)
		vm, err := vms.Create(ctx, newMicroVM("orphan", "missing-"+string(uuid.NewUUID())), metav1.CreateOptions{})
		framework.ExpectNoError(err)
		// Without the controller, no node would ever confirm the deletion.
		ginkgo.DeferCleanup(func(ctx context.Context) error {
			err := vms.Delete(ctx, vm.Name, metav1.DeleteOptions{GracePeriodSeconds: ptr.To[int64](0)})
			if apierrors.IsNotFound(err) {
				return nil
			}
			return err
		})

		ginkgo.By("waiting for the MicroVM node controller to delete it")
		// The controller first waits 40 seconds for the node to register.
		gomega.Eventually(ctx, func(ctx context.Context) error {
			_, err := vms.Get(ctx, vm.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				return nil
			}
			if err != nil {
				return err
			}
			return errors.New("the MicroVM still exists")
		}).WithTimeout(2 * time.Minute).WithPolling(2 * time.Second).Should(gomega.Succeed())
	})

	ginkgo.It("should report on each node whether a MicroVM driver is ready", func(ctx context.Context) {
		nodes, err := e2enode.GetReadySchedulableNodes(ctx, f.ClientSet)
		framework.ExpectNoError(err)
		for _, node := range nodes.Items {
			gomega.Expect(node.Status.Conditions).To(gomega.ContainElement(gomega.HaveField("Type", microVMDriverReady)), "conditions of node %s", node.Name)
		}
	})
})
