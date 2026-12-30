package worker

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	worker "gpustack.ai/gpustack/api/worker/v1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	workerctrl "gpustack.ai/gpustack/pkg/worker/controllers/worker"
)

func TestReservedDiskInputs(t *testing.T) {
	const disk = "/.gpustack-system-disk"
	secret := &core.LocalObjectReference{Name: "gs-system-private"}
	cases := []struct {
		name string
		edit func(*workercore.InstanceSpec)
	}{
		{"workspace claim", func(s *workercore.InstanceSpec) {
			s.Volume = workercore.InstanceVolume{Persistent: secret}
		}},
		{"workspace path", func(s *workercore.InstanceSpec) { s.VolumeMount = disk }},
		{"normalized path", func(s *workercore.InstanceSpec) { s.VolumeMount = "/tmp/.." + disk + "/rootfs" }},
		{"mount root", func(s *workercore.InstanceSpec) { s.VolumeMount = "/" }},
		{"additional claim", func(s *workercore.InstanceSpec) {
			s.AdditionalVolumes = []workercore.InstanceAdditionalVolume{{MountPath: "/data", Persistent: secret}}
		}},
		{"additional path", func(s *workercore.InstanceSpec) {
			s.AdditionalVolumes = []workercore.InstanceAdditionalVolume{modelVolume(disk+"/data", "weights")}
		}},
		{"runtime descriptor", func(s *workercore.InstanceSpec) {
			s.Env = []workercore.InstanceEnvVar{{Name: "GPUSTACK_DISK_DESCRIPTOR", Value: "forged"}}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newInstanceWebhook(&worker.InstanceType{ObjectMeta: meta.ObjectMeta{Name: "cpu"}})
			safe := webhookInstance("probe", "cpu")
			safe.Spec.Stop = true
			safe.Status.Phase = workerctrl.InstancePhaseStopped
			safe.Spec.VolumeMount = disk + "-cache"
			safe.Spec.AdditionalVolumes = []workercore.InstanceAdditionalVolume{{
				MountPath: "/data", Persistent: &core.LocalObjectReference{Name: "gs-systems-data"},
			}}
			_, err := h.ValidateCreate(t.Context(), safe)
			require.NoError(t, err)
			bad := safe.DeepCopy()
			tc.edit(&bad.Spec)
			_, err = h.ValidateCreate(t.Context(), bad)
			require.True(t, kerrors.IsInvalid(err), "%v", err)
			require.ErrorContains(t, err, "reserved system disk")
			_, err = h.ValidateUpdate(t.Context(), safe, bad)
			require.True(t, kerrors.IsInvalid(err), "%v", err)
			require.ErrorContains(t, err, "reserved system disk")

			// An older object may still carry these fields. Allow stopping but not restarting it.
			running := bad.DeepCopy()
			running.Spec.Stop = false
			_, err = h.ValidateUpdate(t.Context(), running, bad)
			require.NoError(t, err)
			_, err = h.ValidateUpdate(t.Context(), bad, running)
			require.True(t, kerrors.IsInvalid(err), "%v", err)
			require.ErrorContains(t, err, "reserved system disk")
		})
	}
}

func TestSystemDiskCapacityAdmission(t *testing.T) {
	const registry = "registry.example:5000"
	const run = "bbbbbbbbbbbb4bbb8bbbbbbbbbbbbbbb"
	digest := "@sha256:" + strings.Repeat("a", 64)
	t.Setenv("GPUSTACK_STUDENT_ROOT_NAMESPACES", "all-personal")
	t.Setenv("GPUSTACK_INSTANCE_SSH_REGISTRY", registry)
	t.Setenv("GPUSTACK_INSTANCE_SSH_RUNTIME", registry+"/login"+digest)
	t.Setenv("GPUSTACK_SYSTEM_DISK_STORAGE_CLASS", "exclusive")
	t.Setenv("GPUSTACK_SYSTEM_DISK_RUNTIME", "disk")
	t.Setenv("GPUSTACK_SYSTEM_DISK_SYNC_IMAGE", registry+"/sync"+digest)
	t.Setenv("GPUSTACK_SYSTEM_DISK_SNAPSHOT_CLASS", "")
	h := newInstanceWebhook(&worker.InstanceType{ObjectMeta: meta.ObjectMeta{Name: "cpu"}})
	inst := webhookInstance("probe", "cpu")
	inst.Namespace = "gpustack-user-1"
	inst.Spec.Image = registry + "/base" + digest
	inst.Spec.VolumeMount = "/workspace"
	inst.Spec.Volume = workercore.InstanceVolume{Persistent: &core.LocalObjectReference{Name: "files"}}
	inst.Spec.Env = []workercore.InstanceEnvVar{
		{Name: "GPUSTACK_ENVIRONMENT_ID", Value: "aaaaaaaaaaaa4aaabaaaaaaaaaaaaaaa"},
		{Name: "GPUSTACK_SYSTEM_DISK_ORIGIN", Value: run},
		{Name: "GPUSTACK_RUN_ID", Value: run},
	}
	t.Setenv("GPUSTACK_SYSTEM_DISK_REQUEST", "50Gi")
	_, err := h.ValidateCreate(t.Context(), inst)
	require.NoError(t, err)
	t.Setenv("GPUSTACK_SYSTEM_DISK_REQUEST", "100Gi")
	_, err = h.ValidateCreate(t.Context(), inst)
	require.True(t, kerrors.IsInvalid(err))
	require.ErrorContains(t, err, "50 GiB")

	inst.Annotations = map[string]string{"gpustack.ai/system-disk-uid": "disk-id"}
	stopped := inst.DeepCopy()
	stopped.Spec.Stop = true
	stopped.Status.Phase = workerctrl.InstancePhaseStopped
	_, err = h.ValidateUpdate(t.Context(), inst, stopped)
	require.NoError(t, err)
	inst.Spec.Env[2].Value = "cccccccccccc4ccc8ccccccccccccccc"
	_, err = h.ValidateUpdate(t.Context(), stopped, inst)
	require.NoError(t, err)
}
