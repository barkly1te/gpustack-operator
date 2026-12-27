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

const testSSHRegistry = "registry.example:5000"

func originalImageFixture(t *testing.T) (*workercore.Instance, *worker.InstanceType, *kueue.ClusterQueue) {
	t.Helper()
	inst, typ, queue := studentRootFixture(t)
	t.Setenv(instanceSSHRegistryEnv, testSSHRegistry)
	t.Setenv(instanceSSHRuntimeEnv, testSSHRegistry+"/tools/login@sha256:"+strings.Repeat("b", 64))
	t.Setenv(instanceSSHPVCEnv, "")
	t.Setenv("GPUSTACK_STUDENT_ROOT_NAMESPACES", "all-personal")
	inst.Spec.Image = testSSHRegistry + "/personal/notebook:gpu"
	inst.Spec.Command = []string{"tail", "-f", "/dev/null"}
	inst.Spec.Ports = append([]workercore.InstancePort{instancePort(8080)}, inst.Spec.Ports...)
	inst.Spec.Env = []workercore.InstanceEnvVar{{Name: "APP", Value: "lab"}, {Name: "NVIDIA_VISIBLE_DEVICES", Value: "all"}}
	return inst, typ, queue
}

func TestStudentRootOriginalImageSSH(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		pvc, gpu, entrypoint, python bool
	}{
		{name: "interactive CPU"},
		{name: "GPU image entrypoint", gpu: true, entrypoint: true},
		{name: "persistent interactive", pvc: true},
		{name: "persistent Python", pvc: true, gpu: true, python: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inst, typ, queue := originalImageFixture(t)
			mode := "mapped"
			objs := []ctrlcli.Object{inst, typ, queue}
			if tc.pvc {
				mode = "container"
				t.Setenv(instanceSSHPVCEnv, mode)
				pvc := claimFixture(core.ClaimBound, "cephfs-nfs", core.ReadWriteMany)
				pvc.Namespace = inst.Namespace
				objs = append(objs, pvc, volumeFixture(""))
				inst.Spec.Volume = workercore.InstanceVolume{Persistent: &core.LocalObjectReference{Name: pvc.Name}}
			}
			if tc.gpu {
				typ.Spec.Acceleratable = true
				typ.Status.Detail = slicedDetail(nodefeature.ManufacturerNVIDIA, false)
				inst.Spec.Resources.Accelerator = ptr.To(qty("1"))
				inst.Spec.Image = testSSHRegistry + "/base/pytorch@sha256:" + strings.Repeat("a", 64)
			}
			if tc.entrypoint {
				inst.Spec.Command = nil
			}
			if tc.python {
				inst.Spec.Command = []string{"/bin/bash", "-ec", "exec tail -f /dev/null", "kb310-python-v1"}
			}
			require.Nil(t, ValidateStudentRoot(inst))
			cli := buildInstanceServiceClient(objs...)
			key := ctrlcli.ObjectKeyFromObject(inst)
			_, err := reconcileInstance(t, cli, inst.Namespace, inst.Name)
			require.NoError(t, err)
			pod, svc := new(core.Pod), new(core.Service)
			require.NoError(t, cli.Get(t.Context(), key, pod))
			require.NoError(t, cli.Get(t.Context(), key, svc))
			require.Len(t, pod.Spec.Containers, 1)
			require.Len(t, pod.Spec.InitContainers, 1)
			require.Len(t, svc.Spec.Ports, 2)
			assert.Equal(t, intstr.FromInt32(8080), svc.Spec.Ports[0].TargetPort)
			assert.Equal(t, int32(22), svc.Spec.Ports[1].Port)
			assert.Equal(t, intstr.FromInt32(2222), svc.Spec.Ports[1].TargetPort)
			assert.False(t, pod.Spec.HostNetwork || pod.Spec.HostIPC || pod.Spec.HostPID)
			assert.Equal(t, ptr.To(false), pod.Spec.AutomountServiceAccountToken)
			assert.Equal(t, ptr.To(false), pod.Spec.ShareProcessNamespace)
			assert.Equal(t, core.SeccompProfileTypeRuntimeDefault, pod.Spec.SecurityContext.SeccompProfile.Type)
			workspace := findVolume(pod, "workspace")
			require.NotNil(t, workspace)
			if tc.pvc {
				assert.Nil(t, pod.Spec.HostUsers)
				require.NotNil(t, workspace.PersistentVolumeClaim)
				assert.Equal(t, inst.Spec.Volume.Persistent.Name, workspace.PersistentVolumeClaim.ClaimName)
			} else {
				assert.Equal(t, ptr.To(false), pod.Spec.HostUsers)
				assert.NotNil(t, workspace.EmptyDir)
			}
			main := pod.Spec.Containers[0]
			assert.Equal(t, inst.Spec.Image, main.Image)
			assert.Equal(t, ptr.To(int64(0)), main.SecurityContext.RunAsUser)
			assert.Equal(t, ptr.To(false), main.SecurityContext.Privileged)
			assert.Equal(t, ptr.To(false), main.SecurityContext.AllowPrivilegeEscalation)
			assert.Equal(t, []core.Capability{"ALL"}, main.SecurityContext.Capabilities.Drop)
			assert.ElementsMatch(t, []core.Capability{
				"CHOWN", "DAC_OVERRIDE", "FOWNER", "FSETID", "KILL", "SETGID", "SETUID", "SETPCAP", "SYS_CHROOT", "AUDIT_WRITE",
			}, main.SecurityContext.Capabilities.Add)
			assert.Equal(t, svc.Spec.Ports[1].TargetPort, main.ReadinessProbe.TCPSocket.Port)
			assert.Equal(t, int32(8080), main.Ports[0].ContainerPort)
			assert.Equal(t, int32(2222), main.Ports[1].ContainerPort)
			wantEnv := []core.EnvVar{{Name: "APP", Value: "lab"}}
			if !tc.gpu {
				wantEnv = append(wantEnv, core.EnvVar{Name: "NVIDIA_VISIBLE_DEVICES", Value: "void"})
			}
			assert.Equal(t, wantEnv, main.Env)
			if tc.entrypoint || tc.python {
				require.NotNil(t, main.Lifecycle)
				assert.Equal(t, inst.Spec.Command, main.Command)
				assert.Equal(t, []string{"/run/kb310-bin/kb310-ssh", "start", mode}, main.Lifecycle.PostStart.Exec.Command)
			} else {
				assert.Nil(t, main.Lifecycle)
				assert.Equal(t, []string{"/run/kb310-bin/kb310-ssh", "serve", mode}, main.Command)
			}
			assertSSHRuntimeMounts(t, pod, inst.Name)
		})
	}
}

func assertSSHRuntimeMounts(t *testing.T, pod *core.Pod, instanceName string) {
	t.Helper()
	main := pod.Spec.Containers[0]
	installer := pod.Spec.InitContainers[0]
	assert.Equal(t, testSSHRegistry+"/tools/login@sha256:"+strings.Repeat("b", 64), installer.Image)
	assert.Equal(t, []string{"/kb310-ssh", "install"}, installer.Command)
	assert.Equal(t, []core.EnvVar{{Name: "NVIDIA_VISIBLE_DEVICES", Value: "void"}}, installer.Env)
	assert.Equal(t, []core.Capability{"ALL"}, installer.SecurityContext.Capabilities.Drop)
	assert.Empty(t, installer.SecurityContext.Capabilities.Add)
	assert.Equal(t, ptr.To(false), installer.SecurityContext.AllowPrivilegeEscalation)
	assert.Equal(t, ptr.To(true), installer.SecurityContext.ReadOnlyRootFilesystem)
	for name := range installer.Resources.Limits {
		assert.Contains(t, []core.ResourceName{core.ResourceCPU, core.ResourceMemory, core.ResourceEphemeralStorage}, name)
	}
	require.Len(t, installer.VolumeMounts, 1)
	stage := installer.VolumeMounts[0]
	assert.Equal(t, "/stage", stage.MountPath)
	assert.False(t, stage.ReadOnly)
	require.NotNil(t, findVolume(pod, stage.Name).EmptyDir)
	assert.Contains(t, main.VolumeMounts, core.VolumeMount{Name: stage.Name, MountPath: "/run/kb310-bin", ReadOnly: true})
	assert.Contains(t, main.VolumeMounts, core.VolumeMount{
		Name: "sshd-authorized-keys", MountPath: "/var/run/sshd-authorized-keys", ReadOnly: true,
	})
	keys := findVolume(pod, "sshd-authorized-keys").Secret
	require.NotNil(t, keys)
	assert.Equal(t, instanceName, keys.SecretName)
	assert.Equal(t, []core.KeyToPath{{Key: "authorized_keys", Path: "authorized_keys"}}, keys.Items)
	for _, volume := range pod.Spec.Volumes {
		assert.Nil(t, volume.HostPath)
		assert.Nil(t, volume.Projected)
	}
}

func TestStudentRootOriginalImageRejected(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*testing.T, *workercore.Instance)
	}{
		{"organization", func(_ *testing.T, i *workercore.Instance) { i.Namespace = "gpustack-org" }},
		{"noncanonical personal", func(_ *testing.T, i *workercore.Instance) { i.Namespace = "gpustack-user-012" }},
		{"unapproved", func(t *testing.T, _ *workercore.Instance) { t.Setenv("GPUSTACK_STUDENT_ROOT_NAMESPACES", "") }},
		{"missing runtime", func(t *testing.T, _ *workercore.Instance) { t.Setenv(instanceSSHRuntimeEnv, "") }},
		{"runtime tag", func(t *testing.T, _ *workercore.Instance) {
			t.Setenv(instanceSSHRuntimeEnv, testSSHRegistry+"/tools/login:latest")
		}},
		{"runtime tagged digest", func(t *testing.T, _ *workercore.Instance) {
			t.Setenv(instanceSSHRuntimeEnv, testSSHRegistry+"/tools/login:stable@sha256:"+strings.Repeat("c", 64))
		}},
		{"registry port", func(t *testing.T, i *workercore.Instance) {
			t.Setenv(instanceSSHRegistryEnv, "registry.example:65536")
			i.Spec.Image = "registry.example:65536/torch/image:latest"
			t.Setenv(instanceSSHRuntimeEnv, "registry.example:65536/tools/login@sha256:"+strings.Repeat("c", 64))
		}},
		{"external runtime", func(t *testing.T, _ *workercore.Instance) {
			t.Setenv(instanceSSHRuntimeEnv, "other.example/tools/login@sha256:"+strings.Repeat("c", 64))
		}},
		{"registry path", func(t *testing.T, _ *workercore.Instance) {
			t.Setenv(instanceSSHRegistryEnv, testSSHRegistry+"/personal")
		}},
		{"invalid source", func(_ *testing.T, i *workercore.Instance) { i.Spec.Image = testSSHRegistry + "/invalid@" }},
		{"missing key", func(_ *testing.T, i *workercore.Instance) { i.Spec.SSHPublicKey = nil }},
		{"foreign key", func(_ *testing.T, i *workercore.Instance) { i.Spec.SSHPublicKey.Name = "other" }},
		{"listener collision", func(_ *testing.T, i *workercore.Instance) { i.Spec.Ports[0].Port = 2222 }},
		{"duplicate", func(_ *testing.T, i *workercore.Instance) { i.Spec.Ports[0].Port = 22 }},
		{"privileged", func(_ *testing.T, i *workercore.Instance) { i.Spec.Privileged = true }},
		{"extra volume", func(_ *testing.T, i *workercore.Instance) {
			i.Spec.AdditionalVolumes = []workercore.InstanceAdditionalVolume{{MountPath: "/data"}}
		}},
		{"wrong mount", func(_ *testing.T, i *workercore.Instance) { i.Spec.VolumeMount = "/root" }},
		{"foreign claim", func(t *testing.T, i *workercore.Instance) {
			t.Setenv(instanceSSHPVCEnv, "container")
			i.Spec.Volume = workercore.InstanceVolume{Persistent: &core.LocalObjectReference{Name: "other/work"}}
		}},
		{"empty workspace", func(_ *testing.T, i *workercore.Instance) { i.Spec.Volume.Ephemeral.Capacity = qty("0") }},
		{"no limits", func(_ *testing.T, i *workercore.Instance) { i.Spec.Resources = nil }},
		{"RDMA", func(_ *testing.T, i *workercore.Instance) { i.Spec.Resources.Interface = ptr.To(qty("1")) }},
		{"slice", func(_ *testing.T, i *workercore.Instance) { i.Spec.Resources.AcceleratorSlicedMemoryPercentage = 25 }},
		{"partition", func(_ *testing.T, i *workercore.Instance) { i.Spec.Resources.AcceleratorPartitionedProfile = "1g.10gb" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inst, typ, queue := originalImageFixture(t)
			tc.edit(t, inst)
			require.NotNil(t, ValidateStudentRoot(inst))
			cli := buildInstanceServiceClient(inst, typ, queue)
			_, err := reconcileInstance(t, cli, inst.Namespace, inst.Name)
			require.NoError(t, err)
			key := ctrlcli.ObjectKeyFromObject(inst)
			require.True(t, kerrors.IsNotFound(cli.Get(t.Context(), key, new(core.Pod))))
			require.True(t, kerrors.IsNotFound(cli.Get(t.Context(), key, new(core.Service))))
		})
	}
}

func TestStudentRootOriginalImageCompatibility(t *testing.T) {
	for _, tc := range []struct {
		name    string
		ports   []workercore.InstancePort
		edit    func(*testing.T, *workercore.Instance)
		sidecar bool
	}{
		{name: "no ports"},
		{name: "application only", ports: []workercore.InstancePort{instancePort(2222)}},
		{name: "UDP 22", ports: []workercore.InstancePort{{Port: 22, Protocol: core.ProtocolUDP}}},
		{name: "disabled", ports: []workercore.InstancePort{instancePort(22)}, sidecar: true,
			edit: func(t *testing.T, _ *workercore.Instance) { t.Setenv(instanceSSHRegistryEnv, "") }},
		{name: "other registry", ports: []workercore.InstancePort{instancePort(22)}, sidecar: true,
			edit: func(_ *testing.T, i *workercore.Instance) { i.Spec.Image = testSSHRegistry + "1/other/image:tag" }},
		{name: "PVC default", ports: []workercore.InstancePort{instancePort(22)}, sidecar: true,
			edit: func(_ *testing.T, i *workercore.Instance) {
				i.Spec.Volume = workercore.InstanceVolume{Persistent: &core.LocalObjectReference{Name: "models"}}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inst, typ, queue := originalImageFixture(t)
			t.Setenv(instanceSSHRuntimeEnv, "")
			inst.Spec.Ports = tc.ports
			if tc.edit != nil {
				tc.edit(t, inst)
			}
			require.Nil(t, ValidateStudentRoot(inst))
			pvc := claimFixture(core.ClaimBound, "cephfs-nfs", core.ReadWriteMany)
			pvc.Namespace = inst.Namespace
			cli := buildInstanceServiceClient(inst, typ, queue, pvc, volumeFixture(""))
			_, err := reconcileInstance(t, cli, inst.Namespace, inst.Name)
			require.NoError(t, err)
			key := ctrlcli.ObjectKeyFromObject(inst)
			pod, svc := new(core.Pod), new(core.Service)
			require.NoError(t, cli.Get(t.Context(), key, pod))
			require.Empty(t, pod.Spec.InitContainers)
			require.Nil(t, pod.Spec.HostUsers)
			if tc.sidecar {
				require.Len(t, pod.Spec.Containers, 2)
				assert.Equal(t, "sshd", pod.Spec.Containers[1].Name)
			} else {
				require.Len(t, pod.Spec.Containers, 1)
				assert.Nil(t, findVolume(pod, "sshd-authorized-keys"))
			}
			assert.Equal(t, inst.Spec.Command, pod.Spec.Containers[0].Command)
			assert.Nil(t, pod.Spec.Containers[0].Lifecycle)
			err = cli.Get(t.Context(), key, svc)
			if len(tc.ports) == 0 {
				require.True(t, kerrors.IsNotFound(err))
				return
			}
			require.NoError(t, err)
			require.Len(t, svc.Spec.Ports, 1)
			assert.Equal(t, tc.ports[0].Protocol, svc.Spec.Ports[0].Protocol)
			assert.Equal(t, intstr.FromInt32(tc.ports[0].Port), svc.Spec.Ports[0].TargetPort)
		})
	}
}

func TestStudentRootOriginalImageRollout(t *testing.T) {
	for _, tc := range []struct {
		name, before, after string
		target              int32
	}{
		{"old Pod during upgrade", "", testSSHRegistry, 22},
		{"in-container Pod during rollback", testSSHRegistry, "", 2222},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inst, typ, queue := originalImageFixture(t)
			t.Setenv(instanceSSHRegistryEnv, tc.before)
			cli := buildInstanceServiceClient(inst, typ, queue)
			_, err := reconcileInstance(t, cli, inst.Namespace, inst.Name)
			require.NoError(t, err)
			key := ctrlcli.ObjectKeyFromObject(inst)
			pod, svc := new(core.Pod), new(core.Service)
			require.NoError(t, cli.Get(t.Context(), key, pod))
			require.NoError(t, cli.Get(t.Context(), key, svc))
			require.Len(t, svc.Spec.Ports, 2)
			assert.Equal(t, intstr.FromInt32(tc.target), svc.Spec.Ports[1].TargetPort)
			before := svc.DeepCopy()
			t.Setenv(instanceSSHRegistryEnv, tc.after)
			pod.Status = core.PodStatus{
				Phase: core.PodRunning,
				Conditions: []core.PodCondition{
					{Type: core.PodScheduled, Status: core.ConditionTrue},
					{Type: core.PodInitialized, Status: core.ConditionTrue},
					{Type: core.PodReady, Status: core.ConditionFalse},
				},
			}
			require.NoError(t, cli.Status().Update(t.Context(), pod))
			_, err = reconcileInstance(t, cli, inst.Namespace, inst.Name)
			require.NoError(t, err)
			require.NoError(t, cli.Get(t.Context(), key, svc))
			assert.Equal(t, before.Spec.Ports, svc.Spec.Ports)
			require.NoError(t, cli.Get(t.Context(), key, inst))
			if tc.target == 22 {
				require.Len(t, inst.Status.Ports, 2)
				assert.Equal(t, before.Spec.Ports[1].NodePort, inst.Status.Ports[1].NodePort)
			} else {
				assert.Empty(t, inst.Status.Ports)
			}
		})
	}
}
