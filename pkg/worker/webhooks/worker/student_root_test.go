package worker

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	workerctrl "gpustack.ai/gpustack/pkg/worker/controllers/worker"
)

func studentAdmissionFixture(t *testing.T) (*InstanceWebhook, *workercore.Instance) {
	t.Helper()
	typ := pinnedType("cpu")
	typ.Spec.UnitResources = workercore.InstanceTypeUnitResources{CPU: "1", RAM: "4Gi"}
	typ.Spec.LocalStorage = "20Gi"
	typ.Status.CPU.Capacity = resource.MustParse("8")
	typ.Status.CPU.OnceMaxRequest = resource.MustParse("8")
	hook := newInstanceWebhook(typ)
	inst := webhookInstance("lab", typ.Name)
	inst.Namespace = "gpustack-user-19"
	inst.Spec.Image = "lab.example/student/pytorch-dev@sha256:" + strings.Repeat("c", 64)
	inst.Spec.Ports = []workercore.InstancePort{{Name: "SSH", Port: 22, Protocol: core.ProtocolTCP}}
	inst.Spec.SSHPublicKey = &core.LocalObjectReference{Name: inst.Name}
	t.Setenv("GPUSTACK_STUDENT_ROOT_IMAGE", inst.Spec.Image)
	t.Setenv("GPUSTACK_STUDENT_ROOT_NAMESPACES", "all-personal")
	t.Setenv("GPUSTACK_INSTANCE_SSH_REGISTRY", "lab.example")
	t.Setenv("GPUSTACK_INSTANCE_SSH_RUNTIME", "lab.example/tools/login@sha256:"+strings.Repeat("e", 64))
	t.Setenv("GPUSTACK_INSTANCE_SSH_PVC", "")
	return hook, inst
}

func TestStudentRootAdmission(t *testing.T) {
	ctx := t.Context()
	hook, inst := studentAdmissionFixture(t)
	require.NoError(t, hook.Default(ctx, inst))
	_, err := hook.ValidateCreate(ctx, inst)
	require.NoError(t, err)
	org := inst.DeepCopy()
	org.Namespace = "gpustack-team"
	_, err = hook.ValidateCreate(ctx, org)
	require.True(t, kerrors.IsInvalid(err))

	stopped := inst.DeepCopy()
	stopped.Spec.Stop = true
	stopped.Status.Phase = workerctrl.InstancePhaseStopped
	modified := stopped.DeepCopy()
	modified.Spec.Command = []string{"sh"}
	_, err = hook.ValidateUpdate(ctx, stopped, modified)
	require.True(t, kerrors.IsInvalid(err))
	_, err = hook.ValidateUpdate(ctx, stopped, inst)
	require.NoError(t, err)

	t.Setenv("GPUSTACK_STUDENT_ROOT_NAMESPACES", "gpustack-user-1")
	_, err = hook.ValidateUpdate(ctx, stopped, inst)
	require.True(t, kerrors.IsInvalid(err))
	t.Setenv("GPUSTACK_STUDENT_ROOT_NAMESPACES", "all-personal")
	t.Setenv("GPUSTACK_STUDENT_ROOT_IMAGE", "")
	_, err = hook.ValidateCreate(ctx, inst)
	require.True(t, kerrors.IsInvalid(err))
	_, err = hook.ValidateUpdate(ctx, stopped, inst)
	require.True(t, kerrors.IsInvalid(err))
	_, err = hook.ValidateUpdate(ctx, inst, stopped)
	require.NoError(t, err)
	_, err = hook.ValidateDelete(ctx, stopped)
	require.NoError(t, err)
}

func TestStudentRootOriginalImageAdmission(t *testing.T) {
	ctx := t.Context()
	hook, inst := studentAdmissionFixture(t)
	inst.Spec.Image = "lab.example/library/pytorch:gpu"
	inst.Spec.Command = []string{"/bin/bash", "-ec", "exec tail -f /dev/null"}
	inst.Spec.Env = []workercore.InstanceEnvVar{{Name: "WORKDIR", Value: "/workspace"}}
	inst.Spec.Ports = append(inst.Spec.Ports, workercore.InstancePort{Name: "app", Port: 8888, Protocol: core.ProtocolTCP})
	require.NoError(t, hook.Default(ctx, inst))
	_, err := hook.ValidateCreate(ctx, inst)
	require.NoError(t, err)
	org := inst.DeepCopy()
	org.Namespace = "gpustack-team"
	_, err = hook.ValidateCreate(ctx, org)
	require.True(t, kerrors.IsInvalid(err))
	collision := inst.DeepCopy()
	collision.Spec.Ports[1].Port = 2222
	_, err = hook.ValidateCreate(ctx, collision)
	require.True(t, kerrors.IsInvalid(err))
	stopped := inst.DeepCopy()
	stopped.Spec.Stop = true
	stopped.Status.Phase = workerctrl.InstancePhaseStopped
	_, err = hook.ValidateUpdate(ctx, stopped, inst)
	require.NoError(t, err)
	t.Setenv("GPUSTACK_INSTANCE_SSH_RUNTIME", "")
	_, err = hook.ValidateCreate(ctx, inst)
	require.True(t, kerrors.IsInvalid(err))
	_, err = hook.ValidateUpdate(ctx, stopped, inst)
	require.True(t, kerrors.IsInvalid(err))
	_, err = hook.ValidateUpdate(ctx, inst, stopped)
	require.NoError(t, err)
	_, err = hook.ValidateDelete(ctx, stopped)
	require.NoError(t, err)
	appOnly := inst.DeepCopy()
	appOnly.Spec.Ports = appOnly.Spec.Ports[1:]
	_, err = hook.ValidateCreate(ctx, appOnly)
	require.NoError(t, err)
}
