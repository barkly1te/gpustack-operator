package worker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrlrecord "k8s.io/client-go/tools/record"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlevent "sigs.k8s.io/controller-runtime/pkg/event"

	gpustack "gpustack.ai/gpustack/api/v1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
)

const placementSize = 10 << 30

func warmingPlacementStore(name string, missing, limit int64) *workercore.NodeModelStore {
	s := placementStore(name, workercore.NodeModelStoreModelStateDownloading, meta.ConditionTrue)
	s.UID = types.UID(name)
	s.Spec.Download.BytesPerSecond = limit << 20
	m := &s.Status.Models[0]
	m.SizeBytes, m.DownloadedBytes, m.Source = placementSize, placementSize-(missing<<20), workercore.NodeModelStoreModelSourceHub
	return s
}

func warmingPlacementObjects(stores ...*workercore.NodeModelStore) []ctrlcli.Object {
	objects := make([]ctrlcli.Object, 0, len(stores)*3)
	for _, nms := range stores {
		objects = append(objects, nms, placementCSINode(nms.Name, true), placementNode(nms.Name, nms.Name))
	}
	return objects
}

// Replay two progress writes through the same event handler as the controller.
func placementUpdates(r *placementRates, s *workercore.NodeModelStore, mibPerSecond int64, end time.Time) {
	first := s.DeepCopy()
	first.Status.Models[0].DownloadedBytes -= 30 * mibPerSecond << 20
	initial := first.DeepCopy()
	initial.Status.Models[0].DownloadedBytes = 0
	now := end.Add(-30 * time.Second)
	h := r.handler(func() time.Time { return now })
	h.Update(context.Background(), ctrlevent.UpdateEvent{ObjectOld: initial, ObjectNew: first}, nil)
	now = end
	h.Update(context.Background(), ctrlevent.UpdateEvent{ObjectOld: first, ObjectNew: s}, nil)
}

func TestModelDeploymentPlacementPreferenceRanksWarmingNodes(t *testing.T) {
	// The second transfer has 640 MiB left at 32 MiB/s (20 seconds).
	for _, c := range []struct {
		name                     string
		missing, measured, limit int64
		faster, slower           string
	}{
		{"higher measured rate", 960, 64, 128, "first", "second"},
		{"same cap but throughput drops", 960, 16, 128, "second", "first"},
		{"more remaining at same throughput", 1920, 64, 128, "second", "first"},
		{"cap constrains observed rate", 960, 64, 16, "second", "first"},
		{"fewer bytes outweigh lower cap", 80, 8, 8, "first", "second"},
		{"unlimited with observations", 960, 64, 0, "first", "second"},
	} {
		t.Run(c.name, func(t *testing.T) {
			first := warmingPlacementStore("first", c.missing, c.limit)
			second := warmingPlacementStore("second", 640, 128)
			ready := placementStore("ready", workercore.NodeModelStoreModelStateReady, meta.ConditionTrue)
			cli := placementDeploymentClient(t, warmingPlacementObjects(ready, first, second)...)
			r := &ModelDeploymentReconciler{Client: cli, APIReader: cli, Recorder: ctrlrecord.NewFakeRecorder(64)}
			now := time.Now()
			placementUpdates(&r.placement, first, c.measured, now)
			placementUpdates(&r.placement, second, 32, now)
			_, err := reconcileModelDeploymentWith(t, r)
			require.NoError(t, err)
			pods := listReplicas(t, cli)
			require.Len(t, pods, 2)
			for _, pod := range pods {
				terms, err := nodeaffinity.NewPreferredSchedulingTerms(podPreference(&pod))
				require.NoError(t, err)
				score := func(host string) int64 { return terms.Score(placementNode(host, host)) }
				assert.Greater(t, score("ready"), score(c.faster))
				assert.Greater(t, score(c.faster), score(c.slower))
				assert.Positive(t, score(c.slower))
				assert.Empty(t, pod.Spec.NodeSelector[core.LabelHostname])
				require.NotNil(t, pod.Spec.Affinity.NodeAffinity)
				assert.Nil(t, pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution)
			}
		})
	}
}

func TestModelPlacementPreferenceReadAndTransfer(t *testing.T) {
	now := time.Now()
	// A 10 GiB read takes 10s on these SSDs and 40s on this HDD.
	for _, c := range []struct {
		name      string
		rate      int64
		sampleAge time.Duration
		want      []string
	}{
		{"remote finishes before HDD", 64, 0, []string{"ssd", "hub", "slow-disk"}},
		{"complete copy wins tie", 32, 0, []string{"ssd", "slow-disk", "hub"}},
		{"remote slows", 16, 0, []string{"ssd", "slow-disk", "hub"}},
		{"expired read disables mixed comparison", 64, 11 * time.Minute, []string{"slow-disk", "ssd", "hub"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			ssd := placementStore("ssd", workercore.NodeModelStoreModelStateReady, meta.ConditionTrue)
			hdd := placementStore("slow-disk", workercore.NodeModelStoreModelStateReady, meta.ConditionTrue)
			hub := warmingPlacementStore("hub", 960, 128)
			read := func(medium string, millis int, at time.Time) map[string]string {
				return map[string]string{placementReadSample: fmt.Sprintf(`{"medium":%q,"generation":1,"bytes":1073741824,"millis":%d,"unix":%d}`, medium, millis, at.Unix())}
			}
			ssd.Annotations = read("SSD", 1000, now)
			hdd.Annotations = read("HDD", 4000, now.Add(-c.sampleAge))
			hub.Annotations = read("SSD", 1000, now)
			rates := &placementRates{}
			placementUpdates(rates, hub, c.rate, now)
			cli := newModelDeploymentClient(warmingPlacementObjects(ssd, hdd, hub)...)
			terms := modelPlacementPreference(context.Background(), cli, testArtifactDigest, placementSize, rates)
			var hosts []string
			for _, term := range terms {
				hosts = append(hosts, term.Preference.MatchExpressions[0].Values...)
			}
			assert.Equal(t, c.want, hosts)
			assert.Equal(t, c.sampleAge == 0, len(terms) == 3)
		})
	}
}

func TestModelPlacementPreferenceFallback(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(*workercore.NodeModelStore)
		rate   int64
		age    time.Duration
	}{
		{"configured only", nil, 0, 0},
		{"unchanged progress", nil, 0, 30 * time.Second},
		{"expired throughput", nil, 32, 3 * time.Minute},
		{"future sample", nil, 32, -time.Minute},
		{"recreated", func(s *workercore.NodeModelStore) { s.UID = "other" }, 32, 0},
		{"other source", func(s *workercore.NodeModelStore) {
			s.Status.Models[0].Source = workercore.NodeModelStoreModelSourcePeer
		}, 32, 0},
		{"missing source", func(s *workercore.NodeModelStore) { s.Status.Models[0].Source = "" }, 32, 0},
		{"wrong digest", func(s *workercore.NodeModelStore) { s.Status.Models[0].Digest = "other" }, 32, 0},
		{"unapplied", func(s *workercore.NodeModelStore) { s.Generation++ }, 32, 0},
		{"missing generation", func(s *workercore.NodeModelStore) { s.Generation = 0; s.Status.ObservedGeneration = 0 }, 32, 0},
		{"new policy", func(s *workercore.NodeModelStore) { s.Generation++; s.Status.ObservedGeneration++ }, 32, 0},
		{"rollback", func(s *workercore.NodeModelStore) { s.Status.Models[0].DownloadedBytes-- }, 32, 0},
		{"no progress", func(s *workercore.NodeModelStore) { s.Status.Models[0].DownloadedBytes = 0 }, 32, 0},
		{"not ready", func(s *workercore.NodeModelStore) { s.Status.Models[0].DownloadedBytes = placementSize }, 32, 0},
		{"missing size", func(s *workercore.NodeModelStore) { s.Status.Models[0].SizeBytes = 0 }, 32, 0},
		{"negative limit", func(s *workercore.NodeModelStore) { s.Spec.Download.BytesPerSecond = -1 }, 32, 0},
		{"stale complete", func(s *workercore.NodeModelStore) {
			s.Status.Models[0].State = workercore.NodeModelStoreModelStateReady
			s.Generation++
		}, 32, 0},
		{"full disk", func(s *workercore.NodeModelStore) {
			s.Status.Capacity = &workercore.NodeModelStoreCapacity{UsedPercent: 100}
		}, 32, 0},
		{"no space", func(s *workercore.NodeModelStore) {
			s.Status.Conditions = append(s.Status.Conditions, gpustack.Condition{Type: "CapacityLow", Status: meta.ConditionTrue})
		}, 32, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := warmingPlacementStore("hub", 960, 128)
			rates := &placementRates{}
			if c.rate != 0 || c.age != 0 {
				placementUpdates(rates, s, c.rate, time.Now().Add(-c.age))
			}
			if c.change != nil {
				c.change(s)
			}
			cli := newModelDeploymentClient(warmingPlacementObjects(s)...)
			assert.Empty(t, modelPlacementPreference(context.Background(), cli, testArtifactDigest, placementSize, rates))
		})
	}
}

func TestModelPlacementPreferenceResyncAndDeletion(t *testing.T) {
	ctx := context.Background()
	s := warmingPlacementStore("hub", 960, 128)
	rates := &placementRates{}
	now := time.Now()
	placementUpdates(rates, s, 32, now)
	h := rates.handler(func() time.Time { return now.Add(2 * time.Minute) })
	h.Update(ctx, ctrlevent.UpdateEvent{ObjectOld: s, ObjectNew: s}, nil)
	require.Zero(t, rates.effective(s, s.Status.Models[0], now.Add(2*time.Minute)))
	require.Positive(t, rates.effective(s, s.Status.Models[0], now))
	h.Delete(ctx, ctrlevent.DeleteEvent{Object: s}, nil)
	assert.Zero(t, rates.effective(s, s.Status.Models[0], now))
}

func TestModelPlacementBinding(t *testing.T) {
	var logs []string
	predicate := placementBinding(funcr.New(func(_, msg string) { logs = append(logs, msg) }, funcr.Options{}))
	pod := &core.Pod{}
	pod.Spec.Volumes = []core.Volume{{VolumeSource: (&ModelDeploymentArtifactRender{}).nodeVolumeSource()}}
	injectModelPlacementPreference(pod, placementHostnameTerm(100, []string{"preferred.example"}))
	bound := pod.DeepCopy()
	bound.Spec.NodeName = "different-node"
	assert.True(t, predicate.Update(ctrlevent.UpdateEvent{ObjectOld: pod, ObjectNew: bound}))
	assert.True(t, predicate.Update(ctrlevent.UpdateEvent{ObjectOld: bound, ObjectNew: bound}))
	require.Len(t, logs, 1)
	assert.Contains(t, logs[0], "preferred.example")
	assert.Contains(t, logs[0], "different-node")
}
