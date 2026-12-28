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
)

type failedRejectionWrite struct {
	ctrlcli.Client
	failure   error
	remaining int
	writes    int
}

func (c *failedRejectionWrite) Update(ctx context.Context, obj ctrlcli.Object, opts ...ctrlcli.UpdateOption) error {
	if inst, ok := obj.(*workercore.Instance); ok && (inst.Annotations[diskRetryAt] != "" || inst.Annotations[diskRejected] != "") {
		c.writes++
		if c.remaining > 0 {
			c.remaining--
			return c.failure
		}
	}
	return c.Client.Update(ctx, obj, opts...)
}

func TestSystemDiskRejectionWriteBack(t *testing.T) {
	quota := kerrors.NewForbidden(core.Resource("persistentvolumeclaims"), "disk", errors.New("exceeded quota"))
	limited := kerrors.NewTooManyRequests("busy", 0)
	unavailable := kerrors.NewServiceUnavailable("temporarily unavailable")
	for _, tc := range []struct {
		name          string
		create, write error
	}{
		{"quota-429", quota, limited}, {"quota-503", quota, unavailable},
		{"throttle-429", limited, limited}, {"throttle-503", limited, unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			inst, c := firstClaimFixture(t, tc.create)
			client := &failedRejectionWrite{Client: c, failure: tc.write, remaining: 1}
			key := ctrlcli.ObjectKeyFromObject(inst)
			_, err := reconcileInstance(t, client, inst.Namespace, inst.Name)
			if kerrors.IsTooManyRequests(tc.create) {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, errDiskQuota)
			}
			require.NoError(t, c.Get(ctx, key, inst))
			assert.Empty(t, inst.Annotations[diskCreating])
			assert.Equal(t, 2, client.writes)
			inst.Spec.Stop = true
			require.NoError(t, c.Update(ctx, inst))
			for range 4 {
				_, err := reconcileInstance(t, client, inst.Namespace, inst.Name)
				require.NoError(t, err)
			}
			require.NoError(t, c.Get(ctx, key, inst))
			assert.Equal(t, InstancePhaseStopped, inst.Status.Phase)
			require.NoError(t, c.Delete(ctx, inst))
			for range 6 {
				_, err := reconcileInstance(t, client, inst.Namespace, inst.Name)
				require.NoError(t, err)
			}
			require.Equal(t, 1, c.calls)
			require.True(t, kerrors.IsNotFound(c.Get(ctx, key, inst)))
		})
	}
}

type transientContentReader struct {
	ctrlcli.Reader
	failures int
	reads    map[string]int
}

func (r *transientContentReader) Get(ctx context.Context, key ctrlcli.ObjectKey, obj ctrlcli.Object, opts ...ctrlcli.GetOption) error {
	if obj.GetObjectKind().GroupVersionKind().Kind == "VolumeSnapshotContent" {
		r.reads[key.Name]++
		if r.reads[key.Name] <= r.failures {
			return kerrors.NewServiceUnavailable("try again")
		}
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func TestSystemDiskIntermittentContent(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failures int
		restart  bool
	}{{"first-read", 1, false}, {"repeated", 2, false}, {"restart", 2, true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			inst, r, pod := testRunningDisk(t, "private")
			l, err := diskIdentity(inst)
			require.NoError(t, err)
			req := ctrl.Request{NamespacedName: ctrlcli.ObjectKeyFromObject(inst)}
			old := snapshotResource("VolumeSnapshot")
			old.SetName("gs-save-prior")
			old.SetNamespace(inst.Namespace)
			old.SetOwnerReferences([]meta.OwnerReference{*meta.NewControllerRef(inst, workercore.SchemeGroupVersionKind("Instance"))})
			old.SetAnnotations(map[string]string{snapshotRun: "earlier-run"})
			require.NoError(t, r.Client.Create(ctx, old))
			readyTestCheckpoint(t, r, old, "confirmed")
			reader := &transientContentReader{Reader: r.APIReader, failures: tc.failures, reads: map[string]int{}}
			r.APIReader = reader
			version, flushed := "v1", ""
			r.diskExec = func(context.Context, *core.Pod, string, []string) (string, error) {
				flushed = version
				return l.Run + ":disk-id", nil
			}
			peak, created := 0, 0
			backoff := false
			step := func() {
				res, err := r.Reconcile(ctx, req)
				require.NoError(t, err)
				if res.RequeueAfter > 5*time.Second {
					backoff = true
				}
				snaps := &unstructured.UnstructuredList{}
				snaps.SetGroupVersionKind(snapshotResource("VolumeSnapshotList").GroupVersionKind())
				require.NoError(t, r.Client.List(ctx, snaps, ctrlcli.InNamespace(inst.Namespace)))
				peak = max(peak, len(snaps.Items)-1)
				for i := range snaps.Items {
					if snapshotField(&snaps.Items[i], "status", "boundVolumeSnapshotContentName") == "" {
						created++
						readyTestCheckpoint(t, r, &snaps.Items[i], fmt.Sprintf("%s-%d", flushed, created))
					}
				}
			}
			for i := range 12 {
				if tc.restart && i%3 == 0 {
					r = &InstanceReconciler{Client: r.Client, APIReader: reader, diskExec: r.diskExec}
				}
				step()
			}
			assert.LessOrEqual(t, peak, 2)
			if tc.failures == 1 {
				assert.Equal(t, 1, created)
			} else {
				assert.True(t, backoff)
				require.NoError(t, r.Client.Get(ctx, req.NamespacedName, pod))
				// Let any candidate just created on the last poll encounter the fault.
				step()
				version = "v2"
				reader.failures = 0
				for range 8 {
					step()
				}
				require.Equal(t, "v2", flushed)
				require.Positive(t, reader.reads[fmt.Sprintf("v2-%d", created)])
			}
			require.LessOrEqual(t, peak, 2)
			require.True(t, kerrors.IsNotFound(r.Client.Get(ctx, req.NamespacedName, pod)))
			require.NoError(t, r.Client.Get(ctx, req.NamespacedName, inst))
			require.Equal(t, InstancePhaseStopped, inst.Status.Phase)
			require.NoError(t, r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(old), old))
			require.Equal(t, "confirmed", snapshotField(old, "status", "boundVolumeSnapshotContentName"))
		})
	}
}

func TestSystemDiskDeferredRejection(t *testing.T) {
	for _, action := range []string{"stop", "delete", "changed-attempt", "changed-run"} {
		t.Run(action, func(t *testing.T) {
			ctx := t.Context()
			inst, c := firstClaimFixture(t, kerrors.NewTooManyRequests("busy", 0))
			client := &failedRejectionWrite{Client: c, failure: kerrors.NewServiceUnavailable("busy"), remaining: 3}
			req := ctrl.Request{NamespacedName: ctrlcli.ObjectKeyFromObject(inst)}
			r := &InstanceReconciler{Client: client, APIReader: c}
			_, err := r.Reconcile(ctx, req)
			require.Error(t, err)
			require.NoError(t, c.Get(ctx, req.NamespacedName, inst))
			require.NotEmpty(t, inst.Annotations[diskCreating])
			if action == "delete" {
				require.NoError(t, c.Delete(ctx, inst))
			} else {
				inst.Spec.Stop = true
				switch action {
				case "changed-attempt":
					inst.Annotations[diskAttempt] = "newer"
				case "changed-run":
					inst.Spec.Env[2].Value = "cccccccccccc4ccc8ccccccccccccccc"
				}
				require.NoError(t, c.Update(ctx, inst))
			}
			_, err = r.Reconcile(ctx, req)
			require.Equal(t, 1, c.calls)
			switch action {
			case "changed-run", "changed-attempt":
				require.ErrorIs(t, err, errDiskRequestChanged)
				require.NoError(t, c.Get(ctx, req.NamespacedName, inst))
				require.NotEmpty(t, inst.Annotations[diskCreating])
				require.Empty(t, inst.Annotations[diskRetryAt])
			case "delete":
				require.NoError(t, err)
				require.True(t, kerrors.IsNotFound(c.Get(ctx, req.NamespacedName, inst)))
			case "stop":
				require.NoError(t, err)
				_, err = r.Reconcile(ctx, req)
				require.NoError(t, err)
				require.NoError(t, c.Get(ctx, req.NamespacedName, inst))
				require.Equal(t, InstancePhaseStopped, inst.Status.Phase)
			}
		})
	}
}

type changedSnapshotReader struct {
	ctrlcli.Reader
	name   string
	change func(ctrlcli.Object)
}

func (r changedSnapshotReader) Get(ctx context.Context, key ctrlcli.ObjectKey, obj ctrlcli.Object, opts ...ctrlcli.GetOption) error {
	if err := r.Reader.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if obj.GetObjectKind().GroupVersionKind().Kind == "VolumeSnapshot" && key.Name == r.name {
		r.change(obj)
	}
	return nil
}

func TestSystemDiskRejectsChangedCandidate(t *testing.T) {
	ctx := t.Context()
	inst, r, pod := testRunningDisk(t, "private")
	l, err := diskIdentity(inst)
	require.NoError(t, err)
	r.diskExec = func(context.Context, *core.Pod, string, []string) (string, error) { return l.Run + ":disk-id", nil }
	first := snapshotResource("VolumeSnapshot")
	key := ctrlcli.ObjectKey{Namespace: inst.Namespace, Name: "gs-save-" + l.Run}
	_, err = r.stopDiskPod(ctx, inst, l)
	require.ErrorIs(t, err, errSavePending)
	require.NoError(t, r.Client.Get(ctx, key, first))
	readyTestCheckpoint(t, r, first, "v1")
	reader := r.APIReader
	r.APIReader = blockedSnapshotContent{reader}
	_, err = r.stopDiskPod(ctx, inst, l)
	require.True(t, kerrors.IsForbidden(err))
	r.APIReader = reader
	_, err = r.stopDiskPod(ctx, inst, l)
	require.ErrorIs(t, err, errSavePending)
	readyNextCheckpoint(t, r, key)
	r.APIReader = blockedSnapshotContent{reader}
	_, err = r.stopDiskPod(ctx, inst, l)
	require.True(t, kerrors.IsForbidden(err))
	for _, change := range []func(ctrlcli.Object){
		func(o ctrlcli.Object) { o.SetUID("replacement") },
		func(o ctrlcli.Object) { o.SetOwnerReferences(nil) },
		func(o ctrlcli.Object) { o.SetAnnotations(map[string]string{snapshotRun: "other"}) },
		func(o ctrlcli.Object) { o.SetDeletionTimestamp(&meta.Time{Time: time.Now()}) },
	} {
		r.APIReader = changedSnapshotReader{reader, key.Name, change}
		_, err = r.stopDiskPod(ctx, inst, l)
		require.ErrorIs(t, err, errSnapshotLimit)
		require.NoError(t, r.Client.Get(ctx, key, first))
		require.NoError(t, r.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(pod), pod))
	}

	// Exercise deletion through the API after the identity checks succeed.
	r.APIReader = reader
	client := r.Client
	rejected := &snapshotDeleteConflict{Client: client}
	r.Client = rejected
	before := inst.Annotations[diskNextSnapshot]
	_, err = r.stopDiskPod(ctx, inst, l)
	require.True(t, kerrors.IsConflict(err))
	require.ErrorIs(t, err, errSnapshotLimit)
	require.NotNil(t, rejected.preconditions)
	require.NotNil(t, rejected.preconditions.UID)
	require.NotNil(t, rejected.preconditions.ResourceVersion)
	require.Equal(t, first.GetUID(), *rejected.preconditions.UID)
	require.Equal(t, first.GetResourceVersion(), *rejected.preconditions.ResourceVersion)
	require.Equal(t, before, inst.Annotations[diskNextSnapshot])

	r.Client = client
	first.SetFinalizers([]string{"example.org/csi-cleanup"})
	require.NoError(t, client.Update(ctx, first))
	for range 2 {
		_, err = r.stopDiskPod(ctx, inst, l)
		require.ErrorIs(t, err, errSnapshotLimit)
		require.NoError(t, client.Get(ctx, key, first))
		require.NotNil(t, first.GetDeletionTimestamp())
		require.NoError(t, client.Get(ctx, ctrlcli.ObjectKeyFromObject(inst), inst))
		require.Equal(t, before, inst.Annotations[diskNextSnapshot])
		require.NoError(t, client.Get(ctx, ctrlcli.ObjectKeyFromObject(pod), pod))
	}
}

type snapshotDeleteConflict struct {
	ctrlcli.Client
	preconditions *meta.Preconditions
}

func (c *snapshotDeleteConflict) Delete(_ context.Context, obj ctrlcli.Object, opts ...ctrlcli.DeleteOption) error {
	c.preconditions = new(ctrlcli.DeleteOptions).ApplyOptions(opts).Preconditions
	return kerrors.NewConflict(core.Resource("volumesnapshots"), obj.GetName(), errors.New("snapshot changed"))
}

func TestSystemDiskLongRetryAfter(t *testing.T) {
	for _, create := range []error{
		kerrors.NewTooManyRequests("busy", 1),
		kerrors.NewForbidden(core.Resource("persistentvolumeclaims"), "disk", errors.New("exceeded quota")),
	} {
		inst, c := firstClaimFixture(t, create)
		client := &failedRejectionWrite{Client: c, failure: kerrors.NewTooManyRequests("retry later", 60), remaining: 1}
		r := &InstanceReconciler{Client: client, APIReader: c}
		req := ctrl.Request{NamespacedName: ctrlcli.ObjectKeyFromObject(inst)}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		res, err := r.Reconcile(ctx, req)
		cancel()
		require.NoError(t, err)
		require.Equal(t, time.Minute, res.RequeueAfter)
		require.Equal(t, 1, client.writes)
		require.Equal(t, 1, c.calls)
	}
}
