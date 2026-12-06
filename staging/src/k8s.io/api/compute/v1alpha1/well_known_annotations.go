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

package v1alpha1

const (
	// MicroVMSelectorAnnotation, set on a Service without a selector, holds a label
	// selector for MicroVMs in the Service's namespace, for example "app=web". The
	// MicroVM endpoints controller then writes the Service's EndpointSlices from the
	// selected MicroVMs, so that kube-proxy, DNS and Gateway implementations route to
	// them like to Pods.
	MicroVMSelectorAnnotation = "compute.k8s.io/microvm-selector"
)
