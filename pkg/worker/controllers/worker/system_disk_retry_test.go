package worker

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
)

type quotaDiskClient struct {
	ctrlcli.Client
	full    bool
	creates int
}

func (c *quotaDiskClient) Create(ctx context.Context, obj ctrlcli.Object, opts ...ctrlcli.CreateOption) error {
	if _, ok := obj.(*core.PersistentVolumeClaim); ok {
		c.creates++
		if c.full {
			return kerrors.NewForbidden(core.Resource("persistentvolumeclaims"), obj.GetName(), errors.New("exceeded quota: protected-details"))
		}
	}
	return c.Client.Create(ctx, obj, opts...)
}

func TestSystemDiskCancelQuotaDenied(t *testing.T) {
	ctx := t.Context()
	withInstancePersistentVolumePlacement(t, false)
	inst, r, _ := diskFixture(t)
	t.Setenv(diskRequest, "100Gi")
	_, typ, queue := newInstanceServiceFixture()
	require.NoError(t, r.Client.Create(ctx, typ))
	require.NoError(t, r.Client.Create(ctx, queue))
	c := &quotaDiskClient{Client: r.Client, full: true}
	key := ctrlcli.ObjectKeyFromObject(inst)
	l, err := diskIdentity(inst)
	require.NoError(t, err)
	claim := ctrlcli.ObjectKey{Namespace: inst.Namespace, Name: SystemDiskClaimPrefix + l.Environment}
	_, err = reconcileInstance(t, c, inst.Namespace, inst.Name)
	require.Error(t, err)
	require.NoError(t, c.Get(ctx, key, inst))
	require.Equal(t, 1, c.creates)
	require.Equal(t, "NotReady", inst.Status.Phase)
	assert.Contains(t, strings.ToLower(inst.Status.PhaseMessage), "quota")
	require.NotContains(t, inst.Status.PhaseMessage, "protected-details")
	require.Empty(t, inst.Annotations[diskPin])
	require.True(t, kerrors.IsNotFound(c.Get(ctx, claim, new(core.PersistentVolumeClaim))))
	require.True(t, kerrors.IsNotFound(c.Get(ctx, key, new(core.Pod))))
	inst.Spec.Stop = true
	require.NoError(t, c.Update(ctx, inst))
	for _, full := range []bool{true, true, true, false, false, false} {
		c.full = full
		_, err = reconcileInstance(t, c, inst.Namespace, inst.Name)
		require.NoError(t, err)
	}
	require.NoError(t, c.Get(ctx, key, inst))
	assert.Equal(t, 1, c.creates)
	require.Equal(t, InstancePhaseStopped, inst.Status.Phase)
	require.True(t, kerrors.IsNotFound(c.Get(ctx, claim, new(core.PersistentVolumeClaim))))
	require.Empty(t, inst.Annotations[diskPin])
	inst.Spec.Stop = false
	inst.Spec.Env[2].Value = "cccccccccccc4ccc8ccccccccccccccc"
	require.NoError(t, c.Update(ctx, inst))
	_, err = reconcileInstance(t, c, inst.Namespace, inst.Name)
	require.NoError(t, err)
	require.NoError(t, c.Get(ctx, key, inst))
	require.Equal(t, 2, c.creates)
	require.Equal(t, "disk-id", inst.Annotations[diskPin])
	require.NoError(t, c.Get(ctx, key, new(core.Pod)))
	require.NoError(t, c.Get(ctx, claim, new(core.PersistentVolumeClaim)))
}

type diskStopConflict struct{ ctrlcli.Client }

func (c diskStopConflict) Update(ctx context.Context, obj ctrlcli.Object, opts ...ctrlcli.UpdateOption) error {
	if inst, ok := obj.(*workercore.Instance); ok && inst.Annotations[diskStopped] != "" {
		return kerrors.NewConflict(core.Resource("instances"), inst.Name, errors.New("stop conflict"))
	}
	return c.Client.Update(ctx, obj, opts...)
}

// Invoke stop while the API request is outstanding and before it has a response.
type outstandingDiskCreate struct {
	ctrlcli.Client
	before   func()
	response string
}

func (c outstandingDiskCreate) Create(ctx context.Context, obj ctrlcli.Object, opts ...ctrlcli.CreateOption) error {
	c.before()
	switch c.response {
	case "denied":
		return kerrors.NewForbidden(core.Resource("persistentvolumeclaims"), obj.GetName(), errors.New("exceeded quota"))
	case "lost":
		return context.DeadlineExceeded
	default:
		return c.Client.Create(ctx, obj, opts...)
	}
}

func TestSystemDiskStopRacesFirstCreate(t *testing.T) {
	for _, response := range []string{"denied", "allocated", "lost"} {
		t.Run(response, func(t *testing.T) {
			ctx := t.Context()
			inst, r, _ := diskFixture(t)
			key := ctrlcli.ObjectKeyFromObject(inst)
			l, err := diskIdentity(inst)
			require.NoError(t, err)
			client := r.Client
			stop := &InstanceReconciler{Client: client, APIReader: client}
			r.Client = outstandingDiskCreate{Client: client, response: response, before: func() {
				live := new(workercore.Instance)
				require.NoError(t, client.Get(ctx, key, live))
				live.Spec.Stop = true
				require.NoError(t, client.Update(ctx, live))
				res, e := stop.reconcileDiskStop(ctx, live)
				require.NoError(t, e)
				require.Positive(t, res.RequeueAfter)
				require.NoError(t, client.Get(ctx, key, live))
				require.Equal(t, InstancePhaseStopping, live.Status.Phase)
				require.Empty(t, live.Annotations[diskStopped])
			}}
			_, err = r.diskClaim(ctx, inst, l)
			require.Error(t, err)
			for range 3 {
				_, err = stop.reconcileDiskStop(ctx, inst)
				require.NoError(t, err)
			}
			live := new(workercore.Instance)
			require.NoError(t, client.Get(ctx, key, live))
			if response == "lost" {
				require.Equal(t, InstancePhaseStopping, live.Status.Phase)
				require.Empty(t, live.Annotations[diskStopped])
				return
			}
			require.Equal(t, InstancePhaseStopped, live.Status.Phase)
			if response == "allocated" {
				require.Equal(t, "disk-id", live.Annotations[diskPin])
				require.Equal(t, "disk-id:unused", live.Annotations[diskUnused])
			} else {
				require.Empty(t, live.Annotations[diskPin])
			}
		})
	}
}

func TestSystemDiskCancelledRequestCannotReplaceClaim(t *testing.T) {
	for _, foreign := range []bool{true, false} {
		ctx := t.Context()
		inst, r, _ := diskFixture(t)
		l, err := diskIdentity(inst)
		require.NoError(t, err)
		pvc, err := r.diskClaim(ctx, inst, l)
		require.NoError(t, err)
		if foreign {
			pvc.Annotations[diskOwner] = "other"
			require.NoError(t, r.Client.Update(ctx, pvc))
		} else {
			require.NoError(t, r.Client.Delete(ctx, pvc))
		}
		inst.Spec.Stop = true
		require.NoError(t, r.Client.Update(ctx, inst))
		c := &quotaDiskClient{Client: r.Client}
		r.Client = c
		_, err = r.stopDiskPod(ctx, inst, l)
		require.Error(t, err)
		require.Zero(t, c.creates)
		require.Empty(t, inst.Annotations[diskStopped])
	}
}

func TestSystemDiskControllerRestartsDuringCheckpoint(t *testing.T) {
	ctx := t.Context()
	inst, r, pod := testRunningDisk(t, "private")
	l, err := diskIdentity(inst)
	require.NoError(t, err)
	r.diskExec = func(context.Context, *core.Pod, string, []string) (string, error) { return l.Run + ":disk-id", nil }
	for range 3 {
		_, err = r.stopDiskPod(ctx, inst, l)
		require.ErrorIs(t, err, errSavePending)
	}
	key := ctrlcli.ObjectKey{Namespace: inst.Namespace, Name: "gs-save-" + l.Run}
	old := snapshotResource("VolumeSnapshot")
	require.NoError(t, r.Client.Get(ctx, key, old))
	readyTestCheckpoint(t, r, old, "v1")
	// A new controller cannot prove that the old candidate is still current.
	r = &InstanceReconciler{Client: r.Client, APIReader: r.APIReader, diskExec: r.diskExec}
	_, err = r.stopDiskPod(ctx, inst, l)
	require.ErrorIs(t, err, errSavePending)
	require.NoError(t, r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(pod), pod))
	readyNextCheckpoint(t, r, key)
	_, err = r.stopDiskPod(ctx, inst, l)
	require.NoError(t, err)
	require.True(t, kerrors.IsNotFound(r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(pod), pod)))
}
