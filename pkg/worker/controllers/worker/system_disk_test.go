package worker

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	storage "k8s.io/api/storage/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	ctrlinterceptor "sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/scheme"
	"gpustack.ai/gpustack/pkg/worker/systemdisk"
)

func diskFixture(t *testing.T) (*workercore.Instance, *InstanceReconciler, *core.Pod) {
	t.Helper()
	inst, typ, _ := originalImageFixture(t)
	inst.UID = "instance-one"
	inst.Spec.Image = testSSHRegistry + "/base@sha256:" + strings.Repeat("a", 64)
	t.Setenv(instanceSSHPVCEnv, "container")
	t.Setenv(diskStorage, "exclusive")
	t.Setenv(diskRuntime, "disk")
	t.Setenv(snapshotClass, "")
	t.Setenv(diskSyncImage, "example.org/sync@sha256:"+strings.Repeat("a", 64))
	t.Setenv(diskRequest, "50Gi")
	t.Setenv(diskGPU, "")
	inst.Spec.Volume = workercore.InstanceVolume{Persistent: &core.LocalObjectReference{Name: "files"}}
	const first = "bbbbbbbbbbbb4bbb8bbbbbbbbbbbbbbb"
	inst.Spec.Env = []workercore.InstanceEnvVar{
		{Name: "GPUSTACK_ENVIRONMENT_ID", Value: "aaaaaaaaaaaa4aaabaaaaaaaaaaaaaaa"},
		{Name: originEnv, Value: first},
		{Name: "GPUSTACK_RUN_ID", Value: first},
	}
	class := &storage.StorageClass{
		ObjectMeta:        meta.ObjectMeta{Name: "exclusive"},
		ReclaimPolicy:     ptr.To(core.PersistentVolumeReclaimDelete),
		VolumeBindingMode: ptr.To(storage.VolumeBindingWaitForFirstConsumer),
		Provisioner:       "test.csi",
	}
	cli := ctrlfake.NewClientBuilder().WithScheme(scheme.Scheme).WithStatusSubresource(&workercore.Instance{}).WithObjects(inst, class).WithInterceptorFuncs(ctrlinterceptor.Funcs{
		Create: func(ctx context.Context, c ctrlcli.WithWatch, obj ctrlcli.Object, opts ...ctrlcli.CreateOption) error {
			obj.SetUID(types.UID("disk-id"))
			if obj.GetObjectKind().GroupVersionKind().Kind == "VolumeSnapshot" {
				obj.SetUID(types.UID("snapshot-" + obj.GetName()))
			}
			if strings.HasSuffix(obj.GetName(), "eeeeeeeeeeee4eee8eeeeeeeeeeeeeee") {
				obj.SetUID("other-claim")
			}
			return c.Create(ctx, obj, opts...)
		},
	}).Build()
	require.NoError(t, cli.Get(t.Context(), ctrlcli.ObjectKeyFromObject(inst), inst))
	r := &InstanceReconciler{Client: cli, APIReader: cli}
	return inst, r, r.convertPodFromInstance(t.Context(), inst, typ, nil)
}

func TestSystemDiskLifecycle(t *testing.T) {
	inst, r, pod := diskFixture(t)
	ctx := t.Context()
	require.Nil(t, ValidateSystemDisk(inst))
	original := pod.DeepCopy()
	require.NoError(t, r.attachSystemDisk(ctx, inst, pod, false))
	require.Equal(t, "disk", *pod.Spec.RuntimeClassName)
	require.Equal(t, "disk-id", inst.Annotations[diskPin])
	vol := pod.Spec.Volumes[len(pod.Spec.Volumes)-1].PersistentVolumeClaim
	key := ctrlcli.ObjectKey{Name: vol.ClaimName, Namespace: inst.Namespace}
	claim := new(core.PersistentVolumeClaim)
	require.NoError(t, r.Client.Get(ctx, key, claim))
	require.Equal(t, []core.PersistentVolumeAccessMode{core.ReadWriteOncePod}, claim.Spec.AccessModes)
	require.Equal(t, systemdisk.Mount, findMount(&pod.Spec.Containers[0], diskVolume).MountPath)
	for i := range pod.Spec.InitContainers {
		if pod.Spec.InitContainers[i].Name == syncName {
			require.True(t, findMount(&pod.Spec.InitContainers[i], diskVolume).ReadOnly)
		} else {
			require.Nil(t, findMount(&pod.Spec.InitContainers[i], diskVolume))
		}
	}
	prior := inst.DeepCopy()
	inst.Spec.Env[2].Value = "cccccccccccc4ccc8ccccccccccccccc"
	require.Nil(t, ImmutableSystemDisk(prior, inst))
	require.NoError(t, r.attachSystemDisk(ctx, inst, original, false))
	env := original.Spec.Containers[0].Env
	var launch systemdisk.Launch
	require.NoError(t, json.Unmarshal([]byte(env[len(env)-1].Value), &launch))
	require.Equal(t, string(claim.UID), launch.ClaimUID)
	require.NotEqual(t, launch.Run, launch.Origin)
	changed := inst.DeepCopy()
	changed.Spec.Env[0].Value = "dddddddddddd4ddd8ddddddddddddddd"
	require.NotNil(t, ImmutableSystemDisk(inst, changed))
	_, err := r.deleteSystemDisk(ctx, inst)
	require.Error(t, err)
	inst.DeletionTimestamp = ptr.To(meta.Now())
	changed = inst.DeepCopy()
	changed.UID = "other"
	_, err = r.deleteSystemDisk(ctx, changed)
	require.Error(t, err)
	pending, err := r.deleteSystemDisk(ctx, inst)
	require.NoError(t, err)
	require.True(t, pending)
	require.True(t, kerrors.IsNotFound(r.Client.Get(ctx, key, claim)))
	pending, err = r.deleteSystemDisk(ctx, inst)
	require.NoError(t, err)
	require.False(t, pending)
	_, err = r.diskClaim(ctx, inst, &launch)
	require.Error(t, err)
}

func TestSystemDiskWaitsForImmediateBinding(t *testing.T) {
	inst, r, pod := diskFixture(t)
	ctx := t.Context()
	class := new(storage.StorageClass)
	require.NoError(t, r.Client.Get(ctx, ctrlcli.ObjectKey{Name: "exclusive"}, class))
	class.VolumeBindingMode = ptr.To(storage.VolumeBindingImmediate)
	require.NoError(t, r.Client.Update(ctx, class))
	require.ErrorContains(t, r.attachSystemDisk(ctx, inst, pod, false), "waiting for private disk binding")
	bindTestDisk(t, r, inst)
	require.NoError(t, r.attachSystemDisk(ctx, inst, pod, false))
	require.NotNil(t, pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution)
}

func TestSystemDiskFailsClosed(t *testing.T) {
	inst, r, pod := diskFixture(t)
	require.Error(t, r.attachSystemDisk(t.Context(), inst, pod, true))
	for _, change := range []func(*workercore.Instance){
		func(i *workercore.Instance) { i.Spec.Privileged = true },
		func(i *workercore.Instance) { i.Spec.Image = "example.org/a:latest" },
		func(i *workercore.Instance) { i.Spec.Env = append(i.Spec.Env, i.Spec.Env[2]) },
		func(i *workercore.Instance) { i.Namespace = "other" },
		func(i *workercore.Instance) { i.Spec.VolumeMount = "/" },
	} {
		got := inst.DeepCopy()
		change(got)
		require.NotNil(t, ValidateSystemDisk(got))
	}
	t.Setenv(diskStorage, "")
	require.NotNil(t, ValidateSystemDisk(inst))
	inst.Spec.Env = nil
	require.Nil(t, ValidateSystemDisk(inst))
	require.NoError(t, r.attachSystemDisk(t.Context(), inst, pod, false))
	pod.Spec.Volumes = append(pod.Spec.Volumes, core.Volume{VolumeSource: core.VolumeSource{
		PersistentVolumeClaim: &core.PersistentVolumeClaimVolumeSource{ClaimName: SystemDiskClaimPrefix + "foreign"},
	}})
	require.Error(t, r.attachSystemDisk(t.Context(), inst, pod, false))
}

func TestSystemDiskSeparateCapacity(t *testing.T) {
	for _, size := range []string{"50Gi", "51200Mi", "53687091200"} {
		t.Run(size, func(t *testing.T) {
			inst, r, pod := diskFixture(t)
			t.Setenv(diskRequest, size)
			inst.Spec.Resources.LocalStorage = resource.MustParse("15Gi")
			require.Nil(t, ValidateSystemDisk(inst))
			require.NoError(t, r.attachSystemDisk(t.Context(), inst, pod, false))
			l, err := diskIdentity(inst)
			require.NoError(t, err)
			pvc, err := r.diskClaim(t.Context(), inst, l)
			require.NoError(t, err)
			require.Zero(t, pvc.Spec.Resources.Requests.Storage().Cmp(resource.MustParse("50Gi")))
			require.Equal(t, "15Gi", inst.Spec.Resources.LocalStorage.String())
		})
	}
}

func TestSystemDiskRejectsOtherRequests(t *testing.T) {
	for _, size := range []string{"", "bad", "0", "-50Gi", "40Gi", "50G", "53687091199", "53687091201", "100Gi", "1Ti"} {
		t.Run(size, func(t *testing.T) {
			inst, r, pod := diskFixture(t)
			t.Setenv(diskRequest, size)
			require.NotNil(t, ValidateSystemDisk(inst))
			require.ErrorContains(t, r.attachSystemDisk(t.Context(), inst, pod, false), "50 GiB")
			require.Empty(t, inst.Annotations[diskCreating])
			pvcs := new(core.PersistentVolumeClaimList)
			require.NoError(t, r.Client.List(t.Context(), pvcs))
			require.Empty(t, pvcs.Items)

			inst.Spec.Env = nil
			require.Nil(t, ValidateSystemDisk(inst))
			require.NoError(t, r.attachSystemDisk(t.Context(), inst, pod, false))
		})
	}
}

func TestSystemDiskReusesLegacyCapacity(t *testing.T) {
	for _, size := range []string{"40Gi", "128Gi"} {
		t.Run(size, func(t *testing.T) {
			ctx := t.Context()
			inst, r, pod := diskFixture(t)
			l, err := diskIdentity(inst)
			require.NoError(t, err)
			claim, err := r.diskClaim(ctx, inst, l)
			require.NoError(t, err)
			// Model an older installation with a pinned, differently sized claim.
			claim.Spec.Resources.Requests[core.ResourceStorage] = resource.MustParse(size)
			require.NoError(t, r.Client.Update(ctx, claim))

			inst.Spec.Env[2].Value = "cccccccccccc4ccc8ccccccccccccccc"
			t.Setenv(diskRequest, "100Gi")
			require.Nil(t, ValidateSystemDisk(inst))
			require.NoError(t, r.attachSystemDisk(ctx, inst, pod, false))
			actual := new(core.PersistentVolumeClaim)
			require.NoError(t, r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(claim), actual))
			require.Equal(t, claim.UID, actual.UID)
			require.Zero(t, actual.Spec.Resources.Requests.Storage().Cmp(resource.MustParse(size)))
		})
	}
}

func TestSystemDiskOneOwnerTwoInstances(t *testing.T) {
	ctx := t.Context()
	a, r, pod := diskFixture(t)
	b := a.DeepCopy()
	b.Name = "other"
	b.UID = ""
	b.ResourceVersion = ""
	b.Spec.Env[0].Value = "eeeeeeeeeeee4eee8eeeeeeeeeeeeeee"
	b.Spec.Env[1].Value = "ffffffffffff4fff8fffffffffffffff"
	b.Spec.Env[2].Value = b.Spec.Env[1].Value
	require.NoError(t, r.Client.Create(ctx, b))
	require.Equal(t, a.Spec.Volume.Persistent, b.Spec.Volume.Persistent)
	require.NoError(t, r.attachSystemDisk(ctx, a, pod, false))
	la, err := diskIdentity(a)
	require.NoError(t, err)
	lb, err := diskIdentity(b)
	require.NoError(t, err)
	first, err := r.diskClaim(ctx, a, la)
	require.NoError(t, err)
	second, err := r.diskClaim(ctx, b, lb)
	require.NoError(t, err)
	require.NotEqual(t, first.Name, second.Name)
	require.NotEqual(t, first.UID, second.UID)
	a.DeletionTimestamp = ptr.To(meta.Now())
	_, err = r.deleteSystemDisk(ctx, a)
	require.NoError(t, err)
	require.True(t, kerrors.IsNotFound(r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(first), first)))
	still, err := r.diskClaim(ctx, b, lb)
	require.NoError(t, err)
	require.Equal(t, second.UID, still.UID)
}
