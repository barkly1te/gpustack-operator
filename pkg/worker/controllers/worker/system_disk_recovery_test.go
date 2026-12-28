package worker

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/systemmeta"
)

type firstClaimResponse struct {
	ctrlcli.Client
	response error
	request  *core.PersistentVolumeClaim
	calls    int
}

func (c *firstClaimResponse) Create(ctx context.Context, obj ctrlcli.Object, opts ...ctrlcli.CreateOption) error {
	if pvc, ok := obj.(*core.PersistentVolumeClaim); ok {
		c.calls++
		if c.request == nil {
			c.request = pvc.DeepCopy()
			return c.response
		}
	}
	return c.Client.Create(ctx, obj, opts...)
}

func firstClaimFixture(t *testing.T, response error) (*workercore.Instance, *firstClaimResponse) {
	t.Helper()
	withInstancePersistentVolumePlacement(t, false)
	inst, r, _ := diskFixture(t)
	t.Setenv(diskRequest, "100Gi")
	_, typ, queue := newInstanceServiceFixture()
	require.NoError(t, r.Client.Create(t.Context(), typ))
	require.NoError(t, r.Client.Create(t.Context(), queue))
	c := &firstClaimResponse{Client: r.Client, response: response}
	return inst, c
}

func TestSystemDiskDeleteAfterCreate(t *testing.T) {
	for _, timing := range []string{"late", "before", "denied"} {
		t.Run(timing, func(t *testing.T) {
			ctx := t.Context()
			response := context.DeadlineExceeded
			if timing == "denied" {
				response = kerrors.NewForbidden(core.Resource("persistentvolumeclaims"), "disk", errors.New("quota"))
			}
			inst, c := firstClaimFixture(t, response)
			key := ctrlcli.ObjectKeyFromObject(inst)
			files := &core.PersistentVolumeClaim{ObjectMeta: meta.ObjectMeta{Name: inst.Spec.Volume.Persistent.Name, Namespace: inst.Namespace}}
			require.NoError(t, c.Client.Create(ctx, files))
			_, err := reconcileInstance(t, c, inst.Namespace, inst.Name)
			require.Error(t, err)
			require.NotNil(t, c.request)
			require.NoError(t, c.Get(ctx, key, inst))
			require.True(t, systemmeta.IsLocked(inst))
			if timing == "before" {
				require.NoError(t, c.Client.Create(ctx, c.request))
			}
			require.NoError(t, c.Delete(ctx, inst))
			retry := func() {
				for range 3 {
					_, err := reconcileInstance(t, c, inst.Namespace, inst.Name)
					require.NoError(t, err)
				}
			}
			retry()
			if timing == "late" {
				live := new(workercore.Instance)
				if assert.NoError(t, c.Get(ctx, key, live)) {
					assert.True(t, systemmeta.IsLocked(live))
				}
				assert.True(t, meta.IsControlledBy(c.request, inst))
				require.NoError(t, c.Client.Create(ctx, c.request))
				retry()
			}
			require.True(t, kerrors.IsNotFound(c.Get(ctx, ctrlcli.ObjectKeyFromObject(c.request), new(core.PersistentVolumeClaim))))
			require.True(t, kerrors.IsNotFound(c.Get(ctx, key, inst)))
			require.NoError(t, c.Get(ctx, ctrlcli.ObjectKeyFromObject(files), files))
			require.Equal(t, 1, c.calls)
		})
	}
}

func TestSystemDiskThrottled(t *testing.T) {
	for _, action := range []string{"retry", "stop", "delete"} {
		t.Run(action, func(t *testing.T) {
			ctx := t.Context()
			inst, c := firstClaimFixture(t, kerrors.NewTooManyRequests("apiserver busy", 3))
			key := ctrlcli.ObjectKeyFromObject(inst)
			res, err := reconcileInstance(t, c, inst.Namespace, inst.Name)
			assert.NoError(t, err)
			assert.GreaterOrEqual(t, res.RequeueAfter, 3*time.Second)
			require.NoError(t, c.Get(ctx, key, inst))
			require.Empty(t, inst.Annotations[diskCreating])
			assert.Contains(t, inst.Status.PhaseMessage, "rate limited")
			// A second reconcile, even on a fresh controller, cannot bypass the deadline.
			res, err = reconcileInstance(t, c, inst.Namespace, inst.Name)
			require.NoError(t, err)
			require.Positive(t, res.RequeueAfter)
			require.Equal(t, 1, c.calls)
			switch action {
			case "retry":
				inst.Annotations[diskRetryAt] = time.Now().Add(-time.Second).Format(time.RFC3339Nano)
				require.NoError(t, c.Update(ctx, inst))
			case "stop":
				inst.Spec.Stop = true
				require.NoError(t, c.Update(ctx, inst))
			case "delete":
				require.NoError(t, c.Delete(ctx, inst))
			}
			for range 3 {
				_, err = reconcileInstance(t, c, inst.Namespace, inst.Name)
				assert.NoError(t, err)
			}
			if action == "delete" {
				require.True(t, kerrors.IsNotFound(c.Get(ctx, key, inst)))
				require.Equal(t, 1, c.calls)
				return
			}
			require.NoError(t, c.Get(ctx, key, inst))
			if action == "stop" {
				require.Equal(t, InstancePhaseStopped, inst.Status.Phase)
				require.Empty(t, inst.Annotations[diskRetryAt])
				require.Equal(t, 1, c.calls)
				return
			}
			require.Equal(t, 2, c.calls)
			require.Equal(t, "disk-id", inst.Annotations[diskPin])
			claim := new(core.PersistentVolumeClaim)
			require.NoError(t, c.Get(ctx, ctrlcli.ObjectKeyFromObject(c.request), claim))
			require.Empty(t, claim.OwnerReferences)
			require.NoError(t, c.Get(ctx, key, new(core.Pod)))
		})
	}
}

type blockedSnapshotContent struct{ ctrlcli.Reader }

func (r blockedSnapshotContent) Get(ctx context.Context, key ctrlcli.ObjectKey, obj ctrlcli.Object, opts ...ctrlcli.GetOption) error {
	if obj.GetObjectKind().GroupVersionKind().Kind == "VolumeSnapshotContent" {
		return kerrors.NewForbidden(core.Resource("volumesnapshotcontents"), key.Name, errors.New("access denied"))
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestSystemDiskCheckpointReadFault(t *testing.T) {
	ctx := t.Context()
	inst, r, pod := testRunningDisk(t, "private")
	l, err := diskIdentity(inst)
	require.NoError(t, err)
	version := "v1"
	var flushed string
	r.diskExec = func(context.Context, *core.Pod, string, []string) (string, error) {
		flushed = version
		return l.Run + ":disk-id", nil
	}
	reader := r.APIReader
	r.APIReader = blockedSnapshotContent{reader}
	req := ctrl.Request{NamespacedName: ctrlcli.ObjectKeyFromObject(inst)}
	checkpoints := func() *unstructured.UnstructuredList {
		snaps := &unstructured.UnstructuredList{}
		snaps.SetGroupVersionKind(snapshotResource("VolumeSnapshotList").GroupVersionKind())
		require.NoError(t, r.Client.List(ctx, snaps, ctrlcli.InNamespace(inst.Namespace)))
		return snaps
	}
	for i := range 12 {
		if i == 6 {
			r = &InstanceReconciler{Client: r.Client, APIReader: r.APIReader, diskExec: r.diskExec}
		}
		res, err := r.Reconcile(ctx, req)
		require.NoError(t, err)
		require.Positive(t, res.RequeueAfter)
		snaps := checkpoints()
		for j := range snaps.Items {
			if snapshotField(&snaps.Items[j], "status", "boundVolumeSnapshotContentName") == "" {
				readyTestCheckpoint(t, r, &snaps.Items[j], fmt.Sprintf("prior-%d", i))
			}
		}
	}
	require.NoError(t, r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(pod), pod))
	require.Len(t, checkpoints().Items, 1)
	r.APIReader = reader
	version = "v2"
	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "v2", flushed)
	require.NoError(t, r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(pod), pod))
	readyNextCheckpoint(t, r, ctrlcli.ObjectKey{Namespace: inst.Namespace, Name: "gs-save-" + l.Run})
	for range 2 {
		_, err = r.Reconcile(ctx, req)
		require.NoError(t, err)
	}
	require.True(t, kerrors.IsNotFound(r.Client.Get(ctx, req.NamespacedName, pod)))
	require.NoError(t, r.Client.Get(ctx, req.NamespacedName, inst))
	require.Equal(t, InstancePhaseStopped, inst.Status.Phase)
	require.Len(t, checkpoints().Items, 2)
	require.NotEmpty(t, inst.Annotations[diskNextSnapshot])
	inst.Spec.Stop = false
	inst.Spec.Env[2].Value = "cccccccccccc4ccc8ccccccccccccccc"
	require.NoError(t, r.Client.Update(ctx, inst))
	_, typ, _ := newInstanceServiceFixture()
	next := r.convertPodFromInstance(ctx, inst, typ, nil)
	require.NoError(t, r.attachSystemDisk(ctx, inst, next, false))
	require.Empty(t, inst.Annotations[diskNextSnapshot])
}

// A late reply for an old Instance must not clear, adopt or delete a new
// request with the same namespace, Instance name and environment.
func TestSystemDiskRecreatedInstance(t *testing.T) {
	ctx := t.Context()
	inst, c := firstClaimFixture(t, context.DeadlineExceeded)
	key := ctrlcli.ObjectKeyFromObject(inst)
	next := inst.DeepCopy()
	_, err := reconcileInstance(t, c, inst.Namespace, inst.Name)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, c.Delete(ctx, inst))
	require.NoError(t, c.Get(ctx, key, inst))
	stale := inst.DeepCopy()
	// Simulate external finalizer removal followed by same-name recreation.
	systemmeta.Unlock(inst)
	require.NoError(t, c.Update(ctx, inst))
	next.ResourceVersion = ""
	next.UID = ""
	require.NoError(t, c.Create(ctx, next))
	require.NotEqual(t, stale.UID, next.UID)
	r := &InstanceReconciler{Client: c, APIReader: c}
	l, err := diskIdentity(next)
	require.NoError(t, err)
	claim, err := r.diskClaim(ctx, next, l)
	require.NoError(t, err)
	_, err = r.deleteSystemDisk(ctx, stale)
	require.Error(t, err)
	require.NoError(t, c.Get(ctx, ctrlcli.ObjectKeyFromObject(claim), claim))
	require.Equal(t, string(next.UID), claim.Annotations[diskOwner])
}

type blockClaimTransfer struct{ ctrlcli.Client }

func (c blockClaimTransfer) Update(ctx context.Context, obj ctrlcli.Object, opts ...ctrlcli.UpdateOption) error {
	if _, ok := obj.(*core.PersistentVolumeClaim); ok {
		return kerrors.NewConflict(core.Resource("persistentvolumeclaims"), obj.GetName(), errors.New("claim changed"))
	}
	return c.Client.Update(ctx, obj, opts...)
}

func TestSystemDiskOwnerTransfer(t *testing.T) {
	ctx := t.Context()
	inst, c := firstClaimFixture(t, nil)
	client := c.Client
	key := ctrlcli.ObjectKeyFromObject(inst)
	_, err := reconcileInstance(t, blockClaimTransfer{client}, inst.Namespace, inst.Name)
	require.True(t, kerrors.IsConflict(err))
	require.NoError(t, client.Get(ctx, key, inst))
	require.True(t, kerrors.IsNotFound(client.Get(ctx, key, new(core.Pod))))
	l, err := diskIdentity(inst)
	require.NoError(t, err)
	diskKey := ctrlcli.ObjectKey{Namespace: inst.Namespace, Name: SystemDiskClaimPrefix + l.Environment}
	pvc := new(core.PersistentVolumeClaim)
	require.NoError(t, client.Get(ctx, diskKey, pvc))
	require.Equal(t, string(pvc.UID), inst.Annotations[diskPin])
	require.True(t, meta.IsControlledBy(pvc, inst))
	for _, change := range []func(*core.PersistentVolumeClaim){
		func(other *core.PersistentVolumeClaim) { other.OwnerReferences[0].APIVersion = "other.example/v1" },
		func(other *core.PersistentVolumeClaim) { other.OwnerReferences[0].UID = "foreign" },
		func(other *core.PersistentVolumeClaim) {
			other.OwnerReferences = append(other.OwnerReferences, meta.OwnerReference{Name: "other"})
		},
		func(other *core.PersistentVolumeClaim) { other.UID = "replacement" },
	} {
		other := pvc.DeepCopy()
		change(other)
		require.False(t, matchesDisk(other, inst, l))
	}

	reconcile := func() {
		_, err := reconcileInstance(t, client, inst.Namespace, inst.Name)
		require.NoError(t, err)
	}
	reconcile()
	require.NoError(t, client.Get(ctx, key, new(core.Pod)))
	require.NoError(t, client.Get(ctx, diskKey, pvc))
	require.Empty(t, pvc.OwnerReferences)
	require.NoError(t, client.Delete(ctx, inst))
	reconcile()
	require.True(t, kerrors.IsNotFound(client.Get(ctx, key, new(core.Pod))))
	require.NoError(t, client.Get(ctx, diskKey, pvc))
	reconcile()
	reconcile()
	require.True(t, kerrors.IsNotFound(client.Get(ctx, diskKey, pvc)))
	require.True(t, kerrors.IsNotFound(client.Get(ctx, key, inst)))
}
