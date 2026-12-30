package worker

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"
	kueuectrlconst "sigs.k8s.io/kueue/pkg/controller/constants"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/deviceplugin"
	"gpustack.ai/gpustack/pkg/systemmeta"
)

func TestConvertPodFromInstance_RunLabel(t *testing.T) {
	const (
		key = "gpustack.ai/run-id"
		run = "125ca7ea0b5b402fb935faaac52d8faf"
	)
	for _, tc := range []struct {
		name       string
		label      string
		persistent bool
		wantLabel  bool
	}{
		{name: "ephemeral", label: run, wantLabel: true},
		{name: "missing"},
		{name: "short", label: "125ca7ea"},
		{name: "non-hex", label: "z" + run[1:]},
		{name: "persistent uses environment", label: run, persistent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inst, it, _ := newInstanceServiceFixture()
			inst.Labels = map[string]string{"example.org/extra": "private", kueuectrlconst.QueueLabel: "wrong"}
			if tc.label != "" {
				inst.Labels[key] = tc.label
			}
			if tc.persistent {
				inst.Spec.Volume = workercore.InstanceVolume{Persistent: &core.LocalObjectReference{Name: "work"}}
				inst.Spec.Env = []workercore.InstanceEnvVar{{Name: "GPUSTACK_RUN_ID", Value: run}}
			}
			cli := buildInstanceClient(inst, it)
			r := &InstanceReconciler{Client: cli, APIReader: cli}
			pod := r.convertPodFromInstance(t.Context(), inst, it, nil)
			require.True(t, meta.IsControlledBy(pod, inst))
			assert.Equal(t, string(inst.UID), pod.Labels[deviceplugin.InstancePartOfLabelKey])
			assert.Equal(t, it.Status.Entrance, pod.Labels[kueuectrlconst.QueueLabel])
			assert.Equal(t, "instances", pod.Labels[systemmeta.ResourceTypeLabel])
			assert.NotContains(t, pod.Labels, "example.org/extra")
			if tc.wantLabel {
				assert.Equal(t, run, pod.Labels[key])
			} else {
				assert.NotContains(t, pod.Labels, key)
			}
			if tc.persistent {
				assert.Contains(t, pod.Spec.Containers[0].Env, core.EnvVar{Name: "GPUSTACK_RUN_ID", Value: run})
			} else {
				assert.Empty(t, pod.Spec.Containers[0].Env)
			}
		})
	}
}

func TestInstanceReconciler_RunLabelBelongsToOneLaunch(t *testing.T) {
	const (
		key   = "gpustack.ai/run-id"
		first = "125ca7ea0b5b402fb935faaac52d8faf"
		next  = "30b867324ca04175b5f44c013173b5a0"
	)
	for _, tc := range []struct {
		name     string
		previous string
	}{
		{name: "previous run", previous: first},
		{name: "legacy Pod without a run label"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inst, it, cq := newInstanceServiceFixture()
			if tc.previous != "" {
				inst.Labels = map[string]string{key: tc.previous}
			}
			cli := buildInstanceServiceClient(inst, it, cq)
			readLabels := func() map[string]string {
				t.Helper()
				pod := new(core.Pod)
				require.NoError(t, cli.Get(t.Context(), ctrlcli.ObjectKeyFromObject(inst), pod))
				return pod.Labels
			}
			reconcileInstanceUntilSettled(t, cli)
			setInstancePodRunning(t, cli)
			updateInstanceSpec(t, cli, func(row *workercore.Instance) { row.Labels = map[string]string{key: next} })
			reconcileInstanceUntilSettled(t, cli)
			if tc.previous == "" {
				assert.NotContains(t, readLabels(), key)
			} else {
				assert.Equal(t, tc.previous, readLabels()[key])
			}
			updateInstanceSpec(t, cli, func(row *workercore.Instance) { row.Spec.Stop = true })
			reconcileInstanceUntilSettled(t, cli)
			updateInstanceSpec(t, cli, func(row *workercore.Instance) { row.Spec.Stop = false })
			reconcileInstanceUntilSettled(t, cli)
			assert.Equal(t, next, readLabels()[key])
		})
	}
}
