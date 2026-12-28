package worker

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	worker "gpustack.ai/gpustack/api/worker/v1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/nodefeature"
)

func studentRootFixture(t *testing.T) (*workercore.Instance, *worker.InstanceType, *kueue.ClusterQueue) {
	t.Helper()
	ssh := workercore.InstancePort{Name: "SSH", Protocol: core.ProtocolTCP, Port: 22}
	inst, typ, queue := newInstanceServiceFixture(ssh)
	inst.Namespace = "gpustack-user-12"
	const repo = "registry.example:5000/student/pytorch-dev@sha256:"
	inst.Spec.Image = repo + strings.Repeat("a", 64)
	inst.Spec.SSHPublicKey = &core.LocalObjectReference{Name: inst.Name}
	inst.Spec.VolumeMount = "/workspace"
	t.Setenv("GPUSTACK_STUDENT_ROOT_IMAGE", repo+strings.Repeat("b", 64)+","+inst.Spec.Image)
	t.Setenv("GPUSTACK_STUDENT_ROOT_NAMESPACES", "gpustack-user-1,"+inst.Namespace)
	return inst, typ, queue
}

func TestStudentRootValidation(t *testing.T) {
	cases := []struct {
		name string
		edit func(*workercore.InstanceSpec)
	}{
		{"command", func(s *workercore.InstanceSpec) { s.Command = []string{"tail", "-f", "/dev/null"} }},
		{"environment", func(s *workercore.InstanceSpec) { s.Env = []workercore.InstanceEnvVar{{Name: "PATH"}} }},
		{"privileged", func(s *workercore.InstanceSpec) { s.Privileged = true }},
		{"no key", func(s *workercore.InstanceSpec) { s.SSHPublicKey = nil }},
		{"other key", func(s *workercore.InstanceSpec) { s.SSHPublicKey.Name = "other" }},
		{"no ports", func(s *workercore.InstanceSpec) { s.Ports = nil }},
		{"other port", func(s *workercore.InstanceSpec) { s.Ports[0].Port = 2222 }},
		{"UDP", func(s *workercore.InstanceSpec) { s.Ports[0].Protocol = core.ProtocolUDP }},
		{"additional mount", func(s *workercore.InstanceSpec) {
			s.AdditionalVolumes = []workercore.InstanceAdditionalVolume{{MountPath: "/data"}}
		}},
		{"PVC", func(s *workercore.InstanceSpec) { s.Volume.Persistent = &core.LocalObjectReference{Name: "pvc"} }},
		{"workspace", func(s *workercore.InstanceSpec) { s.VolumeMount = "/etc" }},
		{"unbounded", func(s *workercore.InstanceSpec) { s.Resources = nil }},
		{"disk", func(s *workercore.InstanceSpec) { s.Resources.LocalStorage = qty("0") }},
		{"RDMA", func(s *workercore.InstanceSpec) { s.Resources.Interface = ptr.To(qty("1")) }},
		{"fraction", func(s *workercore.InstanceSpec) { s.Resources.Accelerator = ptr.To(qty("0.5")) }},
		{"slice", func(s *workercore.InstanceSpec) { s.Resources.AcceleratorSlicedMemoryPercentage = 25 }},
		{"partition", func(s *workercore.InstanceSpec) { s.Resources.AcceleratorPartitionedProfile = "1g.10gb" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inst, _, _ := studentRootFixture(t)
			require.Nil(t, ValidateStudentRoot(inst))
			tc.edit(&inst.Spec)
			require.NotNil(t, ValidateStudentRoot(inst))
		})
	}
}

func TestStudentRootReconcileDenied(t *testing.T) {
	const repo = "registry.example:5000/student/pytorch-dev"
	for _, tc := range []struct {
		name, image, namespace, grant, namespaces string
	}{
		{name: "disabled"},
		{name: "wildcards", grant: "*", namespaces: "*"},
		{name: "missing scope", grant: "exact"},
		{name: "wildcard scope", grant: "exact", namespaces: "*"},
		{name: "mixed scope", grant: "exact", namespaces: "gpustack-user-42,all-personal"},
		{name: "team in personal mode", namespace: "gpustack-team", grant: "exact", namespaces: "all-personal"},
		{name: "zero principal", namespace: "gpustack-user-0", grant: "exact", namespaces: "all-personal"},
		{name: "noncanonical principal", namespace: "gpustack-user-012", grant: "exact", namespaces: "all-personal"},
		{name: "revoked image in personal mode", namespaces: "all-personal"},
		{name: "namespace mismatch", grant: "exact", namespaces: "gpustack-user-123"},
		{name: "organization", namespace: "gpustack-team", grant: "exact", namespaces: "gpustack-team"},
		{name: "tag", image: repo + ":latest", grant: "exact", namespaces: "gpustack-user-12"},
		{name: "bad digest", image: repo + "@sha256:a", grant: "exact", namespaces: "gpustack-user-12"},
		{name: "unqualified", image: "student/pytorch-dev", grant: "exact", namespaces: "gpustack-user-12"},
		{name: "nested path", image: "mirror/archive/student/pytorch-dev@sha256:" + strings.Repeat("a", 64),
			grant: "exact", namespaces: "gpustack-user-12"},
		{name: "unapproved registry", grant: "other/student/pytorch-dev@sha256:" + strings.Repeat("a", 64),
			namespaces: "gpustack-user-12"},
		{name: "revoked digest", grant: repo + "@sha256:" + strings.Repeat("b", 64), namespaces: "gpustack-user-12"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inst, typ, queue := studentRootFixture(t)
			if tc.image != "" {
				inst.Spec.Image = tc.image
			}
			if tc.namespace != "" {
				inst.Namespace = tc.namespace
			}
			grant := tc.grant
			if grant == "exact" {
				grant = inst.Spec.Image
			}
			t.Setenv("GPUSTACK_STUDENT_ROOT_IMAGE", grant)
			t.Setenv("GPUSTACK_STUDENT_ROOT_NAMESPACES", tc.namespaces)
			cli := buildInstanceServiceClient(inst, typ, queue)
			_, err := reconcileInstance(t, cli, inst.Namespace, inst.Name)
			require.NoError(t, err)
			key := ctrlcli.ObjectKeyFromObject(inst)
			require.True(t, kerrors.IsNotFound(cli.Get(t.Context(), key, new(core.Pod))))
			require.True(t, kerrors.IsNotFound(cli.Get(t.Context(), key, new(core.Service))))
			require.NoError(t, cli.Get(t.Context(), key, inst))
			assert.Equal(t, "NotReady", inst.Status.Phase)
			assert.NotEmpty(t, inst.Status.PhaseMessage)
		})
	}
}

func TestStudentRootReconcile(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		gpu, ordinary, allPersonal bool
	}{
		{name: "CPU"},
		{name: "CPU personal", allPersonal: true},
		{name: "GPU personal", gpu: true, allPersonal: true},
		{name: "ordinary sibling", ordinary: true, allPersonal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inst, typ, queue := studentRootFixture(t)
			if tc.allPersonal {
				t.Setenv("GPUSTACK_STUDENT_ROOT_NAMESPACES", "all-personal")
				inst.Namespace = "gpustack-user-345"
			}
			if tc.gpu {
				typ.Spec.Acceleratable = true
				typ.Status.Detail = slicedDetail(nodefeature.ManufacturerNVIDIA, false)
				inst.Spec.Resources.Accelerator = ptr.To(qty("1"))
			}
			if tc.ordinary {
				inst.Spec.Image = "registry.example:5000/student/pytorch-development:latest"
			}
			cli := buildInstanceServiceClient(inst, typ, queue)
			_, err := reconcileInstance(t, cli, inst.Namespace, inst.Name)
			require.NoError(t, err)
			key := ctrlcli.ObjectKeyFromObject(inst)
			pod, svc := new(core.Pod), new(core.Service)
			require.NoError(t, cli.Get(t.Context(), key, pod))
			require.NoError(t, cli.Get(t.Context(), key, svc))
			require.Len(t, svc.Spec.Ports, 1)
			port := svc.Spec.Ports[0]
			assert.Equal(t, int32(22), port.Port)
			assert.NotZero(t, port.NodePort)
			if tc.ordinary {
				assert.Equal(t, intstr.FromInt32(22), port.TargetPort)
				require.Len(t, pod.Spec.Containers, 2)
				assert.Equal(t, "sshd", pod.Spec.Containers[1].Name)
				assert.Nil(t, pod.Spec.HostUsers)
				assert.True(t, pod.Spec.HostIPC)
				return
			}
			assert.Equal(t, intstr.FromInt32(2222), port.TargetPort)
			assert.Equal(t, ptr.To(false), pod.Spec.HostUsers)
			assert.False(t, pod.Spec.HostIPC || pod.Spec.HostNetwork || pod.Spec.HostPID)
			assert.Equal(t, ptr.To(false), pod.Spec.ShareProcessNamespace)
			assert.Equal(t, ptr.To(false), pod.Spec.AutomountServiceAccountToken)
			assert.Equal(t, core.SeccompProfileTypeRuntimeDefault, pod.Spec.SecurityContext.SeccompProfile.Type)
			require.Len(t, pod.Spec.Containers, 1)
			main := pod.Spec.Containers[0]
			assert.Equal(t, "main", main.Name)
			assert.Empty(t, main.Command)
			assert.Contains(t, main.Env, core.EnvVar{Name: "GPUSTACK_STUDENT_ROOT", Value: "1"})
			assert.Equal(t, int32(2222), main.Ports[0].ContainerPort)
			assert.Equal(t, port.TargetPort, main.ReadinessProbe.TCPSocket.Port)
			sc := main.SecurityContext
			assert.Equal(t, ptr.To[int64](0), sc.RunAsUser)
			assert.Equal(t, ptr.To[int64](0), sc.RunAsGroup)
			assert.Equal(t, ptr.To(false), sc.Privileged)
			assert.Equal(t, ptr.To(false), sc.AllowPrivilegeEscalation)
			assert.Equal(t, []core.Capability{"ALL"}, sc.Capabilities.Drop)
			assert.ElementsMatch(t, []core.Capability{
				"CHOWN", "DAC_OVERRIDE", "FOWNER", "FSETID", "KILL", "SETGID",
				"SETUID", "SETPCAP", "SYS_CHROOT", "AUDIT_WRITE",
			}, sc.Capabilities.Add)
			require.Len(t, pod.Spec.Volumes, 3)
			volumes := map[string]core.Volume{}
			for _, vol := range pod.Spec.Volumes {
				volumes[vol.Name] = vol
			}
			assert.Equal(t, inst.Name, volumes["sshd-authorized-keys"].Secret.SecretName)
			assert.Contains(t, main.VolumeMounts, core.VolumeMount{
				Name: "sshd-authorized-keys", MountPath: "/var/run/sshd-authorized-keys", ReadOnly: true,
			})
			assert.Equal(t, core.StorageMediumMemory, volumes["shm"].EmptyDir.Medium)
			qtyEqual(t, qty("1Gi"), *volumes["shm"].EmptyDir.SizeLimit, "shm")
			limits := core.ResourceList{
				core.ResourceCPU:              qty("1"),
				core.ResourceMemory:           qty("2Gi"),
				core.ResourceEphemeralStorage: qty("10Gi"),
			}
			if tc.gpu {
				gpu := nodefeature.GetAcceleratableResourceName(
					nodefeature.ManufacturerNVIDIA, workercore.DeviceAllocationModeExclusive,
				)
				limits[gpu] = qty("1")
			} else {
				assert.Contains(t, main.Env, core.EnvVar{Name: "NVIDIA_VISIBLE_DEVICES", Value: "void"})
			}
			assertResourceList(t, limits, main.Resources.Limits, "main")
		})
	}
}

func TestStudentRootPortReadiness(t *testing.T) {
	inst, typ, queue := studentRootFixture(t)
	cli := buildInstanceServiceClient(inst, typ, queue)
	key := ctrlcli.ObjectKeyFromObject(inst)
	_, err := reconcileInstance(t, cli, inst.Namespace, inst.Name)
	require.NoError(t, err)
	for _, ready := range []core.ConditionStatus{core.ConditionFalse, core.ConditionTrue, core.ConditionFalse} {
		pod := new(core.Pod)
		require.NoError(t, cli.Get(t.Context(), key, pod))
		pod.Status = core.PodStatus{
			Phase: core.PodRunning,
			Conditions: []core.PodCondition{
				{Type: core.PodScheduled, Status: core.ConditionTrue},
				{Type: core.PodInitialized, Status: core.ConditionTrue},
				{Type: core.PodReady, Status: ready},
			},
		}
		require.NoError(t, cli.Status().Update(t.Context(), pod))
		_, err = reconcileInstance(t, cli, inst.Namespace, inst.Name)
		require.NoError(t, err)
		require.NoError(t, cli.Get(t.Context(), key, inst))
		if ready == core.ConditionTrue {
			require.Len(t, inst.Status.Ports, 1)
			assert.Equal(t, int32(22), inst.Status.Ports[0].Port)
			assert.NotZero(t, inst.Status.Ports[0].NodePort)
		} else {
			assert.Empty(t, inst.Status.Ports)
		}
	}
}

func TestReservedSystemDiskBlocksPod(t *testing.T) {
	inst, typ, queue := newInstanceServiceFixture()
	inst.Spec.Volume = workercore.InstanceVolume{Persistent: &core.LocalObjectReference{Name: "gs-system-private"}}
	cli := buildInstanceServiceClient(inst, typ, queue)
	_, err := reconcileInstance(t, cli, inst.Namespace, inst.Name)
	require.NoError(t, err)
	key := ctrlcli.ObjectKeyFromObject(inst)
	require.True(t, kerrors.IsNotFound(cli.Get(t.Context(), key, new(core.Pod))))
	require.NoError(t, cli.Get(t.Context(), key, inst))
	assert.Equal(t, "NotReady", inst.Status.Phase)
	assert.Contains(t, inst.Status.PhaseMessage, "reserved system disk claim")
}
