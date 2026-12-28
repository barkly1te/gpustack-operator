package worker

import (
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
