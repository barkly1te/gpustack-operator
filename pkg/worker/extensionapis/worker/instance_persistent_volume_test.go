package worker

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"

	worker "gpustack.ai/gpustack/api/worker/v1"
	"gpustack.ai/gpustack/pkg/systemmeta"
)

func TestPrivateClaimNotAWorkspace(t *testing.T) {
	const ns = "default"
	ctx := t.Context()
	cli := admittingClient(admitAll)
	h := &InstancePersistentVolumeHandler{Client: cli, APIReader: cli}
	key := ctrlcli.ObjectKey{Namespace: ns, Name: "gs-system-test"}
	pv := &worker.InstancePersistentVolume{ObjectMeta: meta.ObjectMeta{Namespace: ns, Name: key.Name}}
	_, err := h.OnCreate(ctx, pv, ctrlcli.CreateOptions{})
	require.True(t, kerrors.IsForbidden(err))
	generated := &worker.InstancePersistentVolume{ObjectMeta: meta.ObjectMeta{Namespace: ns, GenerateName: "gs-system-"}}
	_, err = h.OnCreate(ctx, generated, ctrlcli.CreateOptions{})
	require.True(t, kerrors.IsForbidden(err))

	opts := ctrlcli.ListOptions{Namespace: ns}
	stream, err := h.OnWatch(ctx, opts)
	require.NoError(t, err)
	defer stream.Stop()

	// Even a private claim carrying the public label must stay invisible.
	for _, name := range []string{key.Name, "gs-systems-data"} {
		claim := &core.PersistentVolumeClaim{
			ObjectMeta: meta.ObjectMeta{Namespace: ns, Name: name},
			Spec:       core.PersistentVolumeClaimSpec{AccessModes: []core.PersistentVolumeAccessMode{core.ReadWriteOnce}},
		}
		systemmeta.NoteResource(claim, _InstancePersistentVolumeResource, nil)
		require.NoError(t, cli.Create(ctx, claim))
	}
	select {
	case event := <-stream.ResultChan():
		require.Equal(t, "gs-systems-data", event.Object.(*worker.InstancePersistentVolume).Name)
	case <-time.After(5 * time.Second):
		t.Fatal("no ordinary workspace event")
	}
	obj, err := h.OnList(ctx, opts)
	require.NoError(t, err)
	items := obj.(*worker.InstancePersistentVolumeList).Items
	require.Len(t, items, 1)
	require.Equal(t, "gs-systems-data", items[0].Name)
	_, err = h.OnGet(ctx, key, ctrlcli.GetOptions{})
	require.True(t, kerrors.IsNotFound(err))
	events := &InstancePersistentVolumeEventsHandler{Client: cli, APIReader: cli}
	_, err = events.OnGet(ctx, key, ctrlcli.GetOptions{})
	require.True(t, kerrors.IsNotFound(err))
	_, err = h.OnUpdate(ctx, pv, pv, ctrlcli.UpdateOptions{})
	require.True(t, kerrors.IsNotFound(err))
	require.True(t, kerrors.IsNotFound(h.OnDelete(ctx, pv, ctrlcli.DeleteOptions{})))
	require.NoError(t, cli.Get(ctx, key, new(core.PersistentVolumeClaim)))
}
