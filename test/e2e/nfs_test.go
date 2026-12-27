//go:build e2e

/*
Copyright 2026 Enrico Bianchi.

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

package e2e

import (
	"fmt"
	"os"
	"os/exec"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/henryx/kubebird/test/utils"
)

// The suite deploys an NFS server into the Kind cluster (see setupNFS),
// for the ReadWriteMany volume async replication needs: NFS Ganesha, in
// userspace, through the nfs-ganesha-server-and-external-provisioner image,
// which also provisions a directory of its export per PersistentVolumeClaim
// of nfsStorageClass. Kind's nodes ship mount.nfs.
//
// Choices, found on Kind:
//   - vers=4.0: with 4.1, the default, getattr, readdir and chown failed
//     intermittently with "Remote I/O error" against this Ganesha (every
//     one of six fresh pods; 4.0 and 3 none).
//   - an in-memory export (emptyDir medium Memory): it never depends on
//     the host's filesystem (Ganesha's VFS backend misbehaved on btrfs),
//     and the specs write little. Ganesha checks a claim's size against the
//     export's free space, so sizeLimit must exceed what the specs request.
//   - -grace-period=0: the export doesn't survive a restart anyway, and
//     the default 90s grace period after one fails clients' requests.
const (
	nfsNamespace    = "nfs"
	nfsImage        = "registry.k8s.io/sig-storage/nfs-provisioner:v4.0.8"
	nfsProvisioner  = "kubebird.github.io/e2e-nfs"
	nfsStorageClass = "kubebird-e2e-nfs"
)

// nfsManifest deploys the NFS server and provisioner, its RBAC and
// nfsStorageClass.
var nfsManifest = fmt.Sprintf(`apiVersion: v1
kind: Namespace
metadata:
  name: %[1]s
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: nfs-provisioner
  namespace: %[1]s
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: kubebird-e2e-nfs-provisioner
rules:
  - apiGroups: [""]
    resources: ["persistentvolumes"]
    verbs: ["get", "list", "watch", "create", "delete"]
  - apiGroups: [""]
    resources: ["persistentvolumeclaims"]
    verbs: ["get", "list", "watch", "update"]
  - apiGroups: ["storage.k8s.io"]
    resources: ["storageclasses"]
    verbs: ["get", "list", "watch"]
  - apiGroups: [""]
    resources: ["events"]
    verbs: ["create", "update", "patch"]
  - apiGroups: [""]
    resources: ["services", "endpoints"]
    verbs: ["get"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: kubebird-e2e-nfs-provisioner
subjects:
  - kind: ServiceAccount
    name: nfs-provisioner
    namespace: %[1]s
roleRef:
  kind: ClusterRole
  name: kubebird-e2e-nfs-provisioner
  apiGroup: rbac.authorization.k8s.io
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: nfs-provisioner-leader
  namespace: %[1]s
rules:
  - apiGroups: [""]
    resources: ["endpoints"]
    verbs: ["get", "list", "watch", "create", "update", "patch"]
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    verbs: ["get", "list", "watch", "create", "update", "patch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: nfs-provisioner-leader
  namespace: %[1]s
subjects:
  - kind: ServiceAccount
    name: nfs-provisioner
    namespace: %[1]s
roleRef:
  kind: Role
  name: nfs-provisioner-leader
  apiGroup: rbac.authorization.k8s.io
---
apiVersion: v1
kind: Service
metadata:
  name: nfs-provisioner
  namespace: %[1]s
spec:
  selector:
    app: nfs-provisioner
  ports:
    - {name: nfs, port: 2049}
    - {name: nfs-udp, port: 2049, protocol: UDP}
    - {name: nlockmgr, port: 32803}
    - {name: nlockmgr-udp, port: 32803, protocol: UDP}
    - {name: mountd, port: 20048}
    - {name: mountd-udp, port: 20048, protocol: UDP}
    - {name: rquotad, port: 875}
    - {name: rquotad-udp, port: 875, protocol: UDP}
    - {name: rpcbind, port: 111}
    - {name: rpcbind-udp, port: 111, protocol: UDP}
    - {name: statd, port: 662}
    - {name: statd-udp, port: 662, protocol: UDP}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: nfs-provisioner
  namespace: %[1]s
spec:
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app: nfs-provisioner
  template:
    metadata:
      labels:
        app: nfs-provisioner
    spec:
      serviceAccountName: nfs-provisioner
      containers:
        - name: nfs-provisioner
          image: %[2]s
          args: ["-provisioner=%[3]s", "-grace-period=0"]
          ports:
            - {name: nfs, containerPort: 2049}
            - {name: nfs-udp, containerPort: 2049, protocol: UDP}
            - {name: nlockmgr, containerPort: 32803}
            - {name: nlockmgr-udp, containerPort: 32803, protocol: UDP}
            - {name: mountd, containerPort: 20048}
            - {name: mountd-udp, containerPort: 20048, protocol: UDP}
            - {name: rquotad, containerPort: 875}
            - {name: rquotad-udp, containerPort: 875, protocol: UDP}
            - {name: rpcbind, containerPort: 111}
            - {name: rpcbind-udp, containerPort: 111, protocol: UDP}
            - {name: statd, containerPort: 662}
            - {name: statd-udp, containerPort: 662, protocol: UDP}
          securityContext:
            capabilities:
              add: ["DAC_READ_SEARCH", "SYS_RESOURCE"]
          env:
            - name: POD_IP
              valueFrom: {fieldRef: {fieldPath: status.podIP}}
            - name: SERVICE_NAME
              value: nfs-provisioner
            - name: POD_NAMESPACE
              valueFrom: {fieldRef: {fieldPath: metadata.namespace}}
          volumeMounts:
            - name: export
              mountPath: /export
      volumes:
        - name: export
          emptyDir:
            medium: Memory
            sizeLimit: 2Gi
---
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: %[4]s
provisioner: %[3]s
reclaimPolicy: Delete
mountOptions: ["vers=4.0"]
`, nfsNamespace, nfsImage, nfsProvisioner, nfsStorageClass)

// setupNFS deploys the NFS server and provisioner into the Kind cluster
// and waits for it to be ready.
func setupNFS() {
	By("deploying an NFS server and provisioner into the Kind cluster")
	cmd := exec.Command("kubectl", "apply", "-f", "-")
	cmd.Stdin = strings.NewReader(nfsManifest)
	_, err := utils.Run(cmd)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to deploy the NFS provisioner")

	cmd = exec.Command("kubectl", "rollout", "status", "deployment/nfs-provisioner", "-n", nfsNamespace, "--timeout=5m")
	_, err = utils.Run(cmd)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "The NFS provisioner didn't become ready")
}

// teardownNFS removes the NFS server, its StorageClass and its cluster
// RBAC.
func teardownNFS() {
	By("removing the NFS provisioner")
	cmd := exec.Command("kubectl", "delete", "-f", "-", "--ignore-not-found", "--timeout=2m")
	cmd.Stdin = strings.NewReader(nfsManifest)
	_, _ = utils.Run(cmd)
}

// nfsCutRule is the iptables rule cutNodeFromNFS inserts into the Kind
// node's OUTPUT chain: it drops the node's own NFS traffic (the kernel
// client, which every NFS mount on the node goes through), not the pods'
// (forwarded, not output), so the server keeps running and only the mounts
// hang, as with an unreachable NFS server and a hard mount.
var nfsCutRule = []string{"OUTPUT", "-p", "tcp", "--dport", "2049", "-j", "DROP",
	"-m", "comment", "--comment", "kubebird-e2e-nfs-cut"}

// kindNodeExec runs a command in the Kind cluster's node container, the
// suite's cluster having a single node, through $CONTAINER_TOOL (docker
// by default).
func kindNodeExec(args ...string) (string, error) {
	cluster := os.Getenv("KIND_CLUSTER")
	if cluster == "" {
		cluster = "kind"
	}
	tool := os.Getenv("CONTAINER_TOOL")
	if tool == "" {
		tool = "docker"
	}
	return utils.Run(exec.Command(tool, append([]string{"exec", cluster + "-control-plane"}, args...)...))
}

// cutNodeFromNFS cuts the Kind node off from the NFS server (see
// nfsCutRule), and returns a function reconnecting it, to run with defer
// in the spec: deferred, it runs before AfterEach, whose failure dump reads
// the NFS volume, and on a failed spec too. Reconnecting twice is
// harmless.
func cutNodeFromNFS() func() {
	By("cutting the Kind node off from the NFS server")
	return addKindNodeRule(nfsCutRule)
}

// addKindNodeRule inserts an iptables rule first in its chain on the Kind
// node, and returns a function removing it, harmless to run twice.
func addKindNodeRule(rule []string) func() {
	iptables := func(action string) error {
		_, err := kindNodeExec(append([]string{"iptables", action}, rule...)...)
		return err
	}
	ExpectWithOffset(2, iptables("-I")).To(Succeed())
	removed := false
	return func() {
		if removed {
			return
		}
		removed = true
		By("removing the Kind node's iptables rule")
		if err := iptables("-D"); err != nil {
			_, _ = fmt.Fprintf(GinkgoWriter, "failed to remove the Kind node's iptables rule %v: %v\n", rule, err)
		}
	}
}
