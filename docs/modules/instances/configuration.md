# GPU Instance Configuration

An `Instance` combines compute sizing from an `InstanceType` with container settings, optional node
pinning, SSH or registry credentials, and workspace or model volumes.

## Contents

- [Resource requests](#resource-requests)
- [Node pinning](#node-pinning)
- [SSH access](#ssh-access)
- [Student root](#student-root)
- [Private registries](#private-registries)
- [Workspace and persistent volumes](#workspace-and-persistent-volumes)
- [Additional volumes](#additional-volumes)
- [Custom InstanceType](#custom-instancetype)

## Resource requests

Configure whole accelerators, a logical slice, or a hardware partition in *`spec.resources`*. See
[Accelerator Requests](../devices/requests.md#instance-api-requests) for per-mode validation rules.

```yaml
apiVersion: worker.gpustack.ai/v1
kind: Instance
metadata:
  name: sliced-workspace
  namespace: team-a
spec:
  type: gpustack--nvidia-a10g-linux-amd64  # required; immutable while running
  image: ubuntu:24.04  # required; immutable while running
  imagePullPolicy: IfNotPresent  # optional, default: IfNotPresent; enum: Always, IfNotPresent, Never
  command:
    - sleep
    - infinity
  privileged: false  # optional, default: false; gated by instance-privileged-allowed
  env:
    - name: WORKSPACE_ENV
      value: dev
  ports:
    - name: http
      port: 8080
      protocol: TCP  # optional, default: TCP; enum: TCP, UDP, SCTP
  resources:
    accelerator: "1"  # must be "1" for sliced or partitioned requests
    acceleratorSlicedMemoryPercentage: 50  # optional, 0..100; copies to cores if cores omitted
    acceleratorSlicedCoresPercentage: 50  # optional, 0..100; copies to memory if memory omitted
    # acceleratorPartitionedProfile: 3g.40gb  # optional; mutually exclusive with slice percentages
    # interface: "2"  # optional; non-negative whole RDMA interface count (requests rdma.shared on main)
    # cpu: "4"  # optional; capped by unitResources.cpu * unit share
    # ram: 32Gi  # optional; capped by unitResources.ram * unit share
    localStorage: 20Gi  # optional, default: 15Gi; capped by InstanceType spec.localStorage
  volumeMount: /workspace  # optional, default: /workspace
  volume:  # required; permanently immutable
    ephemeral:
      capacity: 10Gi
```

- **Running immutability**: *`spec.volume`* is permanently frozen. All other template fields,
  *`nodeName`*, and *`additionalVolumes`* freeze while running and become editable when `spec.stop: true`
  ([Workspace stop and restart](operations.md#workspace-stop-and-restart)).
- **RDMA interfaces**: Set *`spec.resources.interface`* to a non-negative whole number on any
  `InstanceType` (validated even when `spec.stop: true`, editable while stopped). Positive values
  request `device.gpustack.ai/rdma.shared` on `main`, add `IPC_LOCK` and `SYS_RESOURCE` when
  unprivileged (incompatible with `baseline`/`restricted` Pod Security Standards; never on `sshd`),
  and pin `rdma.count > N-1` at `>= 2`. `Instance`s keep `shareProcessNamespace: true` (no `hostPID`).
- **Privileged gate**: Requesting `spec.privileged: true` requires the `instance-privileged-allowed`
  `Setting` (`false` by default). Already-privileged `Instance`s stay editable if the `Setting` is
  disabled later.

## Node pinning

Set *`spec.nodeName`* to pin an `Instance` to one Kubernetes `Node` while keeping Kueue quota and
scheduler checks active:

```diff
 apiVersion: worker.gpustack.ai/v1
 kind: Instance
 metadata:
   name: sliced-workspace
   namespace: team-a
 spec:
   type: gpustack--nvidia-a10g-linux-amd64
+  nodeName: gpu-node-01  # optional; max 253 chars, editable while stopped
```

The controller renders *`spec.nodeName`* as `nodeSelector["kubernetes.io/hostname"]` on the backing
`Pod` (using the `Node`'s hostname label), never as `pod.spec.nodeName`. *`status.nodeName`* reports
where the `Pod` runs.

Admission checks only that the named `Node` exists on `CREATE` (including when `spec.stop: true`).
Pinning a `Node` outside the `InstanceType` pool, or starting an `Instance` whose pinned `Node` was
later removed, is admitted and leaves the `Pod` `Pending`.

## SSH access

Create an `InstanceSSHPublicKey` in the `Instance` namespace and reference it in
*`spec.sshPublicKey`*. Each `InstanceSSHPublicKey` maps to a same-named `Secret` storing
`authorized_keys`.

```yaml
apiVersion: worker.gpustack.ai/v1
kind: InstanceSSHPublicKey
metadata:
  name: workspace-key
  namespace: team-a
spec:
  displayName: Team A key  # optional; max 64 chars
  data: ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIExamplePublicKey user@host  # SSH public key line
---
apiVersion: worker.gpustack.ai/v1
kind: Instance
metadata:
  name: ssh-workspace
  namespace: team-a
spec:
  type: gpustack--nvidia-a10g-linux-amd64
  image: ubuntu:24.04
  command:
    - tail
    - -f
    - /dev/null
  sshPublicKey:
    name: workspace-key  # mounts authorized_keys and adds sshd sidecar
  resources:
    accelerator: "1"
    acceleratorSlicedMemoryPercentage: 20
    acceleratorSlicedCoresPercentage: 100
  volume:
    ephemeral:
      capacity: 1Gi
```

By default, when *`spec.sshPublicKey`* is set the operator adds an `sshd` sidecar (`instance-ssh-server-image`
`Setting`) that enters `main`'s namespaces. On accelerated workspaces, `sshd` requests
`device.gpustack.ai/<manufacturer>.visibility` matching `main`'s card count so the device plugin
grants narrow cgroup access to `main`'s allocated device or partition without extra quota
([Pod request examples](../devices/requests.md#pod-request-examples)).

Once `PHASE` is `Ready`, forward port `22` and connect as `root`:

```bash
kubectl -n team-a wait --for=jsonpath='{.status.phase}'=Ready instance/ssh-workspace --timeout=5m
kubectl -n team-a port-forward pod/ssh-workspace 2222:22
```

```bash
ssh -i ~/.ssh/id_ed25519 -p 2222 root@127.0.0.1
```

To expose SSH without port-forwarding, add `port: 22` under *`spec.ports`* and connect to the
host address in *`status.accessAddresses`* (`instance-access-static-address` or
`instance-access-wildcard-dns` `Setting`s) on the allocated NodePort in *`status.ports`*.

## Student root

In-container SSH is disabled by default. Only trusted administrators should set the worker
environment, approve runtime images and manage access to personal namespaces. Apply the same
settings to **every worker replica**. Both modes below check new launches, including restarts.
Changing the settings leaves existing Pods, their SSH target ports and readiness checks intact.

### Original registry images

Use this mode to log into the workload container without rebuilding its image. Replace the
example runtime digest with the verified SHA-256 digest of the SSH installer.

```yaml
worker:
  env:
    GPUSTACK_STUDENT_ROOT_NAMESPACES: "all-personal"
    GPUSTACK_INSTANCE_SSH_REGISTRY: "registry.example:5000"
    GPUSTACK_INSTANCE_SSH_RUNTIME: "registry.example:5000/tools/login@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
```

The registry is an exact `host[:port]` without a scheme or path. The installer must come
from the same registry by digest, without a tag. Workload images can use a tag or a digest.
This mode requires `all-personal` and a `gpustack-user-<positive principal ID>` namespace.
Other registries retain the default workflow. The reserved student repository follows the
separate rules below.

Request TCP 22 explicitly in *`spec.ports`* and reference the instance's own same-named
`InstanceSSHPublicKey`. Other application ports are preserved. Leave port 2222 free for SSH.
Without TCP 22, a key reference alone adds neither a sidecar nor an SSH installer for these
images. Supply positive CPU, RAM and local storage limits after defaulting. Use CPU or whole
cards. Privileged mode, RDMA, partitions, slices and additional volumes are rejected.

Choose a single workspace mounted at `/workspace`.

- A bounded ephemeral workspace uses `hostUsers: false`, which maps container UID 0 to a
  nonzero UID outside the Pod. Stopping the instance removes the workspace.
- A persistent workspace uses the ordinary SSH sidecar by default. To enable in-container
  SSH with a claim in the instance's own namespace, explicitly set
  `GPUSTACK_INSTANCE_SSH_PVC: "container"` alongside the values above. This leaves
  `hostUsers` unset for volumes such as NFS that may lack user namespace support.

**PVC mode omits UID remapping.** Check storage permissions, export isolation and root
squashing before enabling it. Only files stored on the claim persist across Pod replacement.
Packages installed under system paths such as `/usr` are lost.

An init container with all capabilities dropped runs `/kb310-ssh install`. It writes only
to the dedicated `/stage` volume and receives no keys or workspace. The main container mounts
the executable read-only at `/run/kb310-bin/kb310-ssh` and reads the projected
`/var/run/sshd-authorized-keys/authorized_keys` file.

The command `tail -f /dev/null` becomes `kb310-ssh serve mapped`. For an entrypoint or custom
command, a post-start hook runs `kb310-ssh start mapped` alongside the original program.
The program must remain running. The PVC mode uses `container` in place of `mapped`.
Application environment variables are preserved except for `NVIDIA_VISIBLE_DEVICES`, which is
reserved for device assignment and set to `void` for CPU workloads.

The main container runs as UID/GID 0 with the same capability limits and private namespaces
as the student image below, subject to the PVC exception above. It receives no host paths
or service account token. The NodePort Service forwards TCP 22 to 2222 when the listener
is in the main container. A TCP probe checks that port before connection details appear.

### Existing student images

The worker reserves the `student/pytorch-dev` repository even when original registry images
are enabled. Configure its approved digests and scope separately, using the same namespace
setting as above when both modes are enabled.

```yaml
worker:
  env:
    GPUSTACK_STUDENT_ROOT_IMAGE: "registry.example:5000/student/pytorch-dev@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    GPUSTACK_STUDENT_ROOT_NAMESPACES: "all-personal"
```

Use `all-personal` alone to enable the approved images for every existing and future
`gpustack-user-<positive principal ID>` namespace. Organization and system namespaces remain
excluded. To limit access to specific personal namespaces, use an exact comma-separated list
such as `gpustack-user-12,gpustack-user-19`. An empty scope disables access.

Each entry in the comma-separated image list must use
`<registry>/student/pytorch-dev@sha256:<64 lowercase hex digits>`. The worker rejects tags,
wildcards, extra path prefixes and unapproved combinations for this repository.

In the existing `Instance` API, select the exact image, reference an `InstanceSSHPublicKey` with
the same name as the instance, and declare only `{name: SSH, protocol: TCP, port: 22}` in
*`spec.ports`*. Use a bounded ephemeral `/workspace` and CPU-only or exclusive whole cards.

Leave *`spec.command`* and *`spec.env`* empty. Privileged mode, additional mounts, persistent
volumes, RDMA, slices and partitions are rejected. CPU, RAM and local storage limits must be
positive after defaulting. The memory-backed `/dev/shm` is capped at half the RAM limit or
`4Gi`, whichever is smaller. Stopping removes local software and workspace data.

The Pod has one container running as UID/GID 0 with `hostUsers: false`, private IPC, PID and
network namespaces, no service account token, runtime-default seccomp and privilege escalation
disabled. Its only capabilities are `CHOWN`, `DAC_OVERRIDE`, `FOWNER`, `FSETID`, `KILL`, `SETGID`,
`SETUID`, `SETPCAP`, `SYS_CHROOT` and `AUDIT_WRITE`.

The image entrypoint must verify
`GPUSTACK_STUDENT_ROOT=1`, a nonzero external UID for UID 0 in `/proc/self/uid_map`, and the
read-only key file `/var/run/sshd-authorized-keys/authorized_keys` before starting key-only
OpenSSH on TCP 2222. These checks also prevent a normal launch on an older Operator. The
NodePort Service forwards port 22 to 2222. A TCP readiness probe checks the listener.

### Validation and rollout

Run the fake-client checks on Linux with the repository's lazy linker setting.

```bash
go test -ldflags='-extldflags=-Wl,-z,lazy' ./pkg/worker/controllers/worker ./pkg/worker/webhooks/worker -run StudentRoot
```

Before rollout, verify user namespace and volume support on isolated
nodes, inspect the live Pod and UID map, check key rejection and successful SSH package
installation, then verify GPU assignment and cross-user network isolation separately.
The local tests cannot establish those runtime properties.

For a student image rotation, list both approved digests during migration. For an installer
rotation, update the single runtime digest. Save any required files and stop affected instances
before revoking access or downgrading the Operator.

## Private registries

Create an `InstanceImagePullSecret` in the same namespace and reference it from
*`spec.imagePullSecret`*. It maps to a same-named `kubernetes.io/dockerconfigjson` `Secret`.

```yaml
apiVersion: worker.gpustack.ai/v1
kind: InstanceImagePullSecret
metadata:
  name: registry-creds
  namespace: team-a
spec:
  registry: registry.example.com  # required on create/update; write-only
  username: robot-team-a  # required on create/update; write-only
  password: <registry-token>  # required on create/update; write-only
  email: ops@example.com  # optional; write-only
```

Set `spec.imagePullSecret.name: registry-creds` on the `Instance`. Credential fields are write-only
and must be supplied together on every create or update.

## Workspace and persistent volumes

*`spec.volume`* mounts at *`spec.volumeMount`* (default `/workspace`) and accepts either
*`ephemeral`* (`EmptyDir` capped at *`capacity`*) or *`persistent`* (an `InstancePersistentVolume`
in the same namespace). Both cannot be set together.

An `InstancePersistentVolume` maps to a same-named `PersistentVolumeClaim` backed either by an
existing Kubernetes `StorageClass` or by a cluster-scoped `InstancePersistentVolumeType` (which
creates a `StorageClass` for NFS or S3):

```yaml
apiVersion: worker.gpustack.ai/v1
kind: InstancePersistentVolumeType  # cluster-scoped; creates a StorageClass
metadata:
  name: shared-nfs
spec:
  nfs:  # set exactly one of nfs or s3
    server: 10.0.0.25  # required; immutable
    share: /exports/workspaces  # required, default: /; immutable
    subDirectory: ${pvc.metadata.namespace}/${pvc.metadata.name}  # optional; immutable
    mountPermissions: "0755"  # optional octal string
  # s3:
  #   endpoint: https://s3.example.com  # required http or https URL
  #   region: us-east-1  # optional; required for AWS
  #   accessKey: <access-key>  # write-only
  #   secretKey: <secret-key>  # write-only
  #   bucket: team-workspaces  # optional; immutable
  #   prefix: ${pvc.metadata.namespace}/${pvc.metadata.name}  # optional; immutable
  #   mounter: geesefs  # optional, default: geesefs; enum: geesefs, rclone, s3fs; immutable
---
apiVersion: worker.gpustack.ai/v1
kind: InstancePersistentVolume  # namespaced; creates a PVC
metadata:
  name: team-a-home
  namespace: team-a
spec:
  type: shared-nfs  # StorageClass name; required only when no default StorageClass exists; immutable
  capacity: 50Gi  # optional, default: 20Gi; immutable
  accessMode: ReadWriteMany  # optional; enum: ReadWriteOnce, ReadWriteMany, ReadOnlyMany, ReadWriteOncePod
```

Reference the volume on `Instance` with `spec.volume.persistent.name: team-a-home`. With
`instance-persistent-volume-placement` `true` (default), the controller injects bound PV node
affinity into the `Instance` `Pod` at creation and waits in `Starting` while an immediate-binding
claim is unbound.

## Additional volumes

Use *`spec.additionalVolumes`* to mount extra volumes into the `main` container (also visible in SSH
sessions). Each entry requires a unique canonical absolute *`mountPath`* distinct from
*`spec.volumeMount`* and exactly one source:

```yaml
apiVersion: worker.gpustack.ai/v1
kind: Instance
metadata:
  name: model-workspace
  namespace: team-a
spec:
  type: gpustack--nvidia-a10g-linux-amd64
  image: ubuntu:24.04
  command:
    - sleep
    - infinity
  volume:
    ephemeral:
      capacity: 10Gi
  additionalVolumes:  # optional; atomic list, editable while stopped
    - mountPath: /data
      readOnly: true  # optional, default: false
      subPath: datasets  # optional; relative path without ".."
      persistent:
        name: team-a-home  # InstancePersistentVolume in this namespace
    - mountPath: /etc/workspace-config
      configMap:
        name: app-config  # ConfigMap in this namespace (or secret.name for a Secret)
    - mountPath: /models/qwen
      model:
        artifactRef:
          name: qwen-7b  # ModelArtifact in this namespace; always read-only, no subPath
    # - mountPath: /host-cache
    #   hostPath:  # requires instance-host-path-volume-allowed: "true"
    #     path: /var/cache/shared
    #     type: Directory
```

| Source | Target resource | Constraints |
|---|---|---|
| *`persistent`* | `InstancePersistentVolume` | Same namespace; DNS-1123 name; respects PV node affinity. |
| *`configMap`* / *`secret`* | `ConfigMap` / `Secret` | Same namespace; DNS-1123 name; missing objects surface on `Pod` events. |
| *`model`* | `ModelArtifact` | Always read-only; *`subPath`* forbidden; mounts PVC directly, hub via `model.csi.gpustack.ai`, or OCI image via kubelet `>= 1.35` and containerd `>= 2.1` ([Model Artifact](../model-delivery/artifact.md#workload-consumption)). |
| *`hostPath`* | Node path | Canonical absolute path; adding or widening a grant requires `instance-host-path-volume-allowed: "true"` (default `false`). |

## Custom InstanceType

Create a custom `InstanceType` when you disable `instance-type-derived-from-node` or want custom
CPU and RAM sizing beside an existing derived pool. Inspect `kubectl get instancetypeflavors` to
read the pool's *`acceleratorGroup`* (or *`generalGroup`*), *`os`*, and *`arch`*:

```yaml
apiVersion: worker.gpustack.ai/v1
kind: InstanceType  # cluster-scoped, short name instype
metadata:
  name: a10g-highmem
spec:
  displayName: NVIDIA A10G High RAM  # optional; editable
  description: Custom sibling with 128Gi unit RAM  # optional; editable
  inactive: false  # optional, default: false; editable (holds new queue admissions)
  acceleratable: true  # required; immutable
  acceleratorGroup: nvidia-a10g  # required when acceleratable is true; immutable
  generalGroup: generic  # optional, default: generic; immutable
  os: linux  # required; immutable
  arch: amd64  # required; immutable
  unitResources:  # required; immutable
    cpu: "16"  # positive integer without unit suffix ("1" required when acceleratable is false)
    ram: 128Gi  # positive integer with case-sensitive "Gi" suffix
  localStorage: 200Gi  # required; positive integer with case-sensitive "Gi" suffix; immutable
```

- **Shared pool queue**: A custom sibling with the same (*`acceleratable`*, *`acceleratorGroup`*,
  *`generalGroup`*, *`os`*, *`arch`*) shares the pool's canonical `ClusterQueue` without
  interrupting running `Instance`s.
- **CPU-only types**: Set `acceleratable: false`, omit *`acceleratorGroup`*, and set
  `unitResources.cpu: "1"` (supply a CPU *`generalGroup`* only when
  `instance-type-aware-cpu-manufacturer` is enabled).
- **Inactive and empty queues**: A new empty queue starts on `Hold` until its first flavor syncs.
  On a populated pool, admin-driven `Hold` activates only when every `InstanceType` and
  `AcceleratorType` fronting that pool sets `spec.inactive: true`.
- **Drain recovery**: With `instance-type-drain-when-no-flavors=true` (default), a marked migration
  drains before emptying and restores the saved stop policy when nodes return without backfilling
  `spec.inactive`. Outside migration, an external `Hold` on a populated active pool clears to `None`,
  while an external `HoldAndDrain` backfills `spec.inactive: true`. The `InstanceType` stays intact.
- **Deleting a sibling**: Deleting one custom `InstanceType` persists `spec.stop: true` on its own
  `Instance`s. With other active siblings, the shared `ClusterQueue` stays active; with only inactive
  siblings on an active, non-deleting queue outside migration, the controller sets `Hold`; if it was
  the last fronting object on the pool, the controller requests `ClusterQueue` deletion.

---

**See also** — [GPU Instances](_index.md) (overview and unit resource presets) · [Accelerator Requests](../devices/requests.md) (slice and partition request rules) · [Model Artifact](../model-delivery/artifact.md) (cached model weights for `model` volumes)

**Next** → [GPU Instance Operations](operations.md) — stop and start workspaces, isolate tenant networks, and query subresources.
