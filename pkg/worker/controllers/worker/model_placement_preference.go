package worker

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/go-logr/logr"
	core "k8s.io/api/core/v1"
	storage "k8s.io/api/storage/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"
	ctrlevent "sigs.k8s.io/controller-runtime/pkg/event"
	ctrlhandler "sigs.k8s.io/controller-runtime/pkg/handler"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"
	ctrlpredicate "sigs.k8s.io/controller-runtime/pkg/predicate"
	ctrlreconcile "sigs.k8s.io/controller-runtime/pkg/reconcile"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	gpustack "gpustack.ai/gpustack/api/v1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/modelstore"
	"gpustack.ai/gpustack/pkg/utils/json"
)

const (
	// Bound the total hostnames added per digest, across all score groups.
	modelPlacementPreferenceWeight = 100
	modelPlacementMaxNodes         = 16

	// nodeModelStoreConditionReady is the condition the plugin keeps True while it serves its node.
	nodeModelStoreConditionReady = "Ready"
)

// modelPlacementCandidate is a node that holds a digest ready to mount or warming toward it.
type modelPlacementCandidate struct {
	node       string
	hostname   string
	model      workercore.NodeModelStoreModel
	wait, read float64
}

// placementPreference returns the preference for the Pods these weights are mounted by: the nodes
// holding or downloading a digest, serving a remote transfer or holding the requested image.
//
// It walks every NodeModelStore, so it is computed only by a pass that creates Pods, once for all of
// them: that keeps a reconcile that creates nothing from paying for it, and gives every member of a
// replica the same term, which Kueue needs because it builds the replica's PodSet from one member.
func (w *modelArtifactWeights) placementPreference(ctx context.Context, cli ctrlcli.Reader, rates *placementRates) []*core.PreferredSchedulingTerm {
	if w == nil || w.Blocked || w.Render == nil {
		return nil
	}

	switch w.Render.Delivery {
	case workercore.ModelDeploymentModelDeliveryNode:
		return modelPlacementPreference(ctx, cli, w.Render.ManifestDigest, w.Render.SizeBytes, rates)
	case workercore.ModelDeploymentModelDeliveryRemote:
		// A remote replica's locality answer is the SOURCE's: the nodes whose source runtime
		// serves the digest are the ones its transfer reads from, so preferring them is the same
		// placement gain the disk preference gives a node-delivered mount.
		if term := modelPlacementModelTransferPreference(ctx, cli, w.Render.ManifestDigest); term != nil {
			return []*core.PreferredSchedulingTerm{term}
		}
	case workercore.ModelDeploymentModelDeliveryImage:
		if term := modelPlacementImagePreference(ctx, cli, w.Render.ImageReference); term != nil {
			return []*core.PreferredSchedulingTerm{term}
		}
	}
	return nil
}

// modelPlacementModelTransferPreference returns the preferred node-affinity term naming the nodes whose
// source runtime currently serves the digest — an admitted generation in the node's model-transfer report.
// It is a preference, never a filter, for the same reasons the disk preference is one: the
// transfer reads from whatever prepared node the replica lands on, and a stale entry costs at
// most a longer transfer.
func modelPlacementModelTransferPreference(ctx context.Context, cli ctrlcli.Reader, digest string) *core.PreferredSchedulingTerm {
	logger := ctrllog.FromContext(ctx)

	stores := new(workercore.NodeModelStoreList)
	if err := cli.List(ctx, stores); err != nil {
		logger.Error(err, "list node model stores for a model-transfer placement preference; none is added")
		return nil
	}

	var hostnames []string
	for i := range stores.Items {
		nms := &stores.Items[i]
		if !nodeModelStoreReady(nms) || nms.Status.ModelTransfer == nil {
			continue
		}
		serving := slices.ContainsFunc(nms.Status.ModelTransfer.Generations, func(g workercore.NodeModelStoreModelTransferGeneration) bool {
			return g.Digest == digest && g.State == workercore.NodeModelStoreModelTransferGenerationStateServing
		})
		if !serving {
			continue
		}
		node := new(core.Node)
		if err := cli.Get(ctx, ctrlcli.ObjectKey{Name: nms.Name}, node); err != nil {
			if ctrlcli.IgnoreNotFound(err) != nil {
				logger.Error(err, "read a Node for a model-transfer placement preference; the node is left out", "node", nms.Name)
			}
			continue
		}
		hostname := node.Labels[core.LabelHostname]
		if hostname == "" {
			continue
		}
		hostnames = append(hostnames, hostname)
	}
	if len(hostnames) == 0 {
		return nil
	}
	slices.Sort(hostnames)
	if len(hostnames) > modelPlacementMaxNodes {
		hostnames = hostnames[:modelPlacementMaxNodes]
	}

	return &core.PreferredSchedulingTerm{
		Weight: modelPlacementPreferenceWeight,
		Preference: core.NodeSelectorTerm{MatchExpressions: []core.NodeSelectorRequirement{
			{Key: core.LabelHostname, Operator: core.NodeSelectorOpIn, Values: hostnames},
		}},
	}
}

// modelPlacementImagePreference returns the preferred node-affinity term naming the nodes kubelet
// reports holding an image artifact's reference, or nil when none does.
//
// A PREFERENCE, NEVER A FILTER, for the same reasons the digest preference is one: Kueue's
// topology-aware scheduling reads the term as a score among the nodes that already fit the Pod, so
// a wrong or stale entry costs at most one pull on another node. And a stale entry is likely:
// the report is kubelet's Node.status.images, bounded by --node-status-max-images (default 50), so
// a node running many images may never name this one, and a collected one lingers until the next
// report. The softness is what makes that affordable: absence only forfeits this round's locality
// gain. No size is read — the CRI size is the compressed image, measured well under the real
// occupancy, and capacity is nobody's question here.
//
// The order is hostname-sorted and then capped, because Node.status.images carries no
// referenced-now or last-used signal for an image: sorting on the names is the only ordering that
// depends on nothing but the candidates, so the members of one replica built from one snapshot
// carry the same list.
func modelPlacementImagePreference(ctx context.Context, cli ctrlcli.Reader, reference string) *core.PreferredSchedulingTerm {
	logger := ctrllog.FromContext(ctx)

	nodes := new(core.NodeList)
	if err := cli.List(ctx, nodes); err != nil {
		logger.Error(err, "list nodes for an image placement preference; none is added")
		return nil
	}

	var hostnames []string
	for i := range nodes.Items {
		node := &nodes.Items[i]
		holds := slices.ContainsFunc(node.Status.Images, func(img core.ContainerImage) bool {
			return slices.Contains(img.Names, reference)
		})
		if !holds {
			continue
		}
		hostname := node.Labels[core.LabelHostname]
		if hostname == "" {
			continue
		}
		hostnames = append(hostnames, hostname)
	}
	if len(hostnames) == 0 {
		return nil
	}
	slices.Sort(hostnames)
	if len(hostnames) > modelPlacementMaxNodes {
		hostnames = hostnames[:modelPlacementMaxNodes]
	}

	return &core.PreferredSchedulingTerm{
		Weight: modelPlacementPreferenceWeight,
		Preference: core.NodeSelectorTerm{MatchExpressions: []core.NodeSelectorRequirement{
			{Key: core.LabelHostname, Operator: core.NodeSelectorOpIn, Values: hostnames},
		}},
	}
}

// modelPlacementPreference compares time to finish fetching and reading the digest.
// A PREFERENCE, NEVER A FILTER. Kueue's topology-aware scheduling reads the term as a node score among
// the nodes that already fit the Pod, so a wrong or stale entry costs at most one download on another
// node. For the same reason a read that fails yields no term rather than an error: holding a Pod back
// because its preference could not be computed would put the file location ahead of compute.
//
// Even a current Ready store needs the driver in CSINode: when the plugin leaves,
// kubelet drops its driver but the store may retain its last Ready condition.
//
// The values are the nodes' kubernetes.io/hostname labels, not their names: TAS keys its nodes by that
// label, and some providers set it to something other than the Node's name.
func modelPlacementPreference(
	ctx context.Context, cli ctrlcli.Reader, digest string, size int64, rates *placementRates,
) []*core.PreferredSchedulingTerm {
	logger := ctrllog.FromContext(ctx)

	stores := new(workercore.NodeModelStoreList)
	if err := cli.List(ctx, stores); err != nil {
		logger.Error(err, "list node model stores for a placement preference; none is added")
		return nil
	}

	now := time.Now()
	var candidates []modelPlacementCandidate
	for i := range stores.Items {
		nms := &stores.Items[i]
		if !currentPlacementStore(nms) {
			continue
		}
		j := slices.IndexFunc(nms.Status.Models, func(m workercore.NodeModelStoreModel) bool { return m.Digest == digest })
		if j < 0 {
			continue
		}
		model := nms.Status.Models[j]
		if model.SizeBytes < 0 || (size > 0 && model.SizeBytes > 0 && size != model.SizeBytes) {
			continue
		}
		var wait float64
		if model.State != workercore.NodeModelStoreModelStateReady {
			rate := rates.effective(nms, model, now)
			if rate <= 0 {
				continue
			}
			wait = float64(model.SizeBytes-model.DownloadedBytes) / rate
		}

		csiNode := new(storage.CSINode)
		if err := cli.Get(ctx, ctrlcli.ObjectKey{Name: nms.Name}, csiNode); err != nil {
			if ctrlcli.IgnoreNotFound(err) != nil {
				logger.Error(err, "read a CSINode for a placement preference; the node is left out", "node", nms.Name)
			}
			continue
		}
		if !csiNodeListsModelDriver(csiNode) {
			continue
		}

		node := new(core.Node)
		if err := cli.Get(ctx, ctrlcli.ObjectKey{Name: nms.Name}, node); err != nil {
			if ctrlcli.IgnoreNotFound(err) != nil {
				logger.Error(err, "read a Node for a placement preference; the node is left out", "node", nms.Name)
			}
			continue
		}
		hostname := node.Labels[core.LabelHostname]
		if hostname == "" || node.Spec.Unschedulable || node.DeletionTimestamp != nil {
			continue
		}

		read := placementReadTime(nms, max(size, model.SizeBytes), now)
		candidates = append(candidates, modelPlacementCandidate{node: nms.Name, hostname: hostname, model: model, wait: wait, read: read})
	}
	// Never compare download-only times to download plus disk times.
	includeRead := !slices.ContainsFunc(candidates, func(c modelPlacementCandidate) bool { return c.read == 0 })
	if includeRead {
		for i := range candidates {
			candidates[i].wait += candidates[i].read
		}
	}
	terms := modelPlacementTerms(candidates)
	logger.V(1).Info("Model placement preferences", "digest", digest, "includesReadTime", includeRead && len(terms) > 0, "terms", terms)
	return terms
}

func placementHostnameTerm(weight int32, hosts []string) *core.PreferredSchedulingTerm {
	return &core.PreferredSchedulingTerm{
		Weight: weight,
		Preference: core.NodeSelectorTerm{MatchExpressions: []core.NodeSelectorRequirement{
			{Key: core.LabelHostname, Operator: core.NodeSelectorOpIn, Values: hosts},
		}},
	}
}

// Prefer a complete copy on equal cost. Break ties at the hostname cap by use and name.
func modelPlacementTerms(candidates []modelPlacementCandidate) []*core.PreferredSchedulingTerm {
	slices.SortFunc(candidates, func(a, b modelPlacementCandidate) int {
		if order := cmp.Compare(a.wait, b.wait); order != 0 {
			return order
		}
		if a.model.State != b.model.State {
			if a.model.State == workercore.NodeModelStoreModelStateReady {
				return -1
			}
			return 1
		}
		if a.model.Referenced != b.model.Referenced {
			if a.model.Referenced {
				return -1
			}
			return 1
		}
		if c := cmp.Compare(lastUsedUnix(b.model), lastUsedUnix(a.model)); c != 0 {
			return c
		}
		return cmp.Compare(a.node, b.node)
	})
	seen := make(map[string]bool)
	var terms []*core.PreferredSchedulingTerm
	var prev modelPlacementCandidate
	for _, c := range candidates {
		if seen[c.hostname] {
			continue
		}
		if len(terms) == 0 || prev.wait != c.wait || prev.model.State != c.model.State {
			terms = append(terms, placementHostnameTerm(modelPlacementPreferenceWeight-int32(len(terms)), nil))
		}
		expr := &terms[len(terms)-1].Preference.MatchExpressions[0]
		expr.Values = append(expr.Values, c.hostname)
		prev = c
		seen[c.hostname] = true
		if len(seen) == modelPlacementMaxNodes {
			break
		}
	}
	return terms
}

func lastUsedUnix(m workercore.NodeModelStoreModel) int64 {
	if m.LastUsedTime == nil {
		return 0
	}

	return m.LastUsedTime.Unix()
}

func nodeModelStoreReady(nms *workercore.NodeModelStore) bool {
	return slices.ContainsFunc(nms.Status.Conditions, func(c gpustack.Condition) bool {
		return c.Type == nodeModelStoreConditionReady && c.Status == meta.ConditionTrue
	})
}

// injectModelPlacementPreference appends terms to a Pod's preferred node affinity, keeping every term
// already there.
//
// A Pod asking Kueue for a preferred topology level gets nothing: with TASBalancedPlacement on, as the
// chart has it, such a PodSet was measured to lose its node-affinity score entirely, so the term would
// claim a preference that nothing honors.
func injectModelPlacementPreference(pod *core.Pod, terms ...*core.PreferredSchedulingTerm) {
	if _, ok := pod.Annotations[kueue.PodSetPreferredTopologyAnnotation]; ok {
		return
	}
	for _, term := range terms {
		if term == nil {
			continue
		}
		if pod.Spec.Affinity == nil {
			pod.Spec.Affinity = &core.Affinity{}
		}
		if pod.Spec.Affinity.NodeAffinity == nil {
			pod.Spec.Affinity.NodeAffinity = &core.NodeAffinity{}
		}
		na := pod.Spec.Affinity.NodeAffinity
		na.PreferredDuringSchedulingIgnoredDuringExecution = append(na.PreferredDuringSchedulingIgnoredDuringExecution, *term.DeepCopy())
	}
}

func currentPlacementStore(s *workercore.NodeModelStore) bool {
	if c := s.Status.Capacity; c != nil && (c.UsedPercent >= 100 || (c.TotalBytes > 0 && c.StoredBytes >= c.TotalBytes)) {
		return false
	}
	return s.DeletionTimestamp == nil && s.Generation > 0 && s.Status.ObservedGeneration == s.Generation && nodeModelStoreReady(s) &&
		!slices.ContainsFunc(s.Status.Conditions, func(c gpustack.Condition) bool { return c.Type == "CapacityLow" && c.Status == meta.ConditionTrue })
}

// A store administrator can report a timed read of the cache volume on the
// NodeModelStore. The medium alone never implies a speed. Unix is the end time in seconds.
const placementReadSample = "modelstore.gpustack.ai/read-sample"

func placementReadTime(s *workercore.NodeModelStore, size int64, now time.Time) float64 {
	var sample struct {
		Medium                          string
		Generation, Bytes, Millis, Unix int64
	}
	raw := s.Annotations[placementReadSample]
	if raw == "" || json.Unmarshal([]byte(raw), &sample) != nil || sample.Generation != s.Generation ||
		(sample.Medium != "SSD" && sample.Medium != "HDD") || sample.Bytes <= 0 || sample.Millis <= 0 ||
		sample.Unix > now.Unix() || sample.Unix < now.Add(-10*time.Minute).Unix() {
		return 0
	}
	return float64(size) * float64(sample.Millis) / 1000 / float64(sample.Bytes)
}

// Each store update publishes an immutable snapshot for concurrent reconciles.
type placementRates struct{ stores sync.Map }

type placementStream struct {
	uid              types.UID
	generation, size int64
	source           workercore.NodeModelStoreModelSource
	digest           string
}

type placementProgress struct {
	at    time.Time
	bytes int64
	rate  float64
}

func (r *placementRates) handler(now func() time.Time) ctrlhandler.EventHandler {
	return ctrlhandler.Funcs{
		UpdateFunc: func(_ context.Context, e ctrlevent.UpdateEvent, _ workqueue.TypedRateLimitingInterface[ctrlreconcile.Request]) {
			old, _ := e.ObjectOld.(*workercore.NodeModelStore)
			store, _ := e.ObjectNew.(*workercore.NodeModelStore)
			if old != nil && store != nil {
				r.observe(old, store, now())
			}
		},
		DeleteFunc: func(_ context.Context, e ctrlevent.DeleteEvent, _ workqueue.TypedRateLimitingInterface[ctrlreconcile.Request]) {
			r.stores.Delete(e.Object.GetName())
		},
	}
}

func (r *placementRates) snapshot(name string) map[placementStream]placementProgress {
	v, _ := r.stores.Load(name)
	samples, _ := v.(map[placementStream]placementProgress)
	return samples
}

// Time changed progress reports, not an initial list, resync or unrelated status write.
func (r *placementRates) observe(old, s *workercore.NodeModelStore, now time.Time) {
	if !currentPlacementStore(s) || s.UID == "" {
		r.stores.Delete(s.Name)
		return
	}
	previous := r.snapshot(s.Name)
	next := make(map[placementStream]placementProgress)
	before := make(map[string]int64, len(old.Status.Models))
	for _, m := range old.Status.Models {
		before[m.Digest] = m.DownloadedBytes
	}
	for _, m := range s.Status.Models {
		if m.State != workercore.NodeModelStoreModelStateDownloading || m.DownloadedBytes <= 0 || m.DownloadedBytes >= m.SizeBytes ||
			(m.Source != workercore.NodeModelStoreModelSourceHub && m.Source != workercore.NodeModelStoreModelSourcePeer) {
			continue
		}
		key := placementStream{s.UID, s.Generation, m.SizeBytes, m.Source, m.Digest}
		p := previous[key]
		if delta := m.DownloadedBytes - before[m.Digest]; delta <= 0 {
			if delta == 0 && p.bytes == m.DownloadedBytes {
				next[key] = p
			}
			continue
		}
		sample := placementProgress{at: now, bytes: m.DownloadedBytes}
		elapsed := now.Sub(p.at)
		if p.bytes > 0 && p.bytes == before[m.Digest] && elapsed >= 5*time.Second && elapsed <= 2*time.Minute {
			sample.rate = float64(sample.bytes-p.bytes) / elapsed.Seconds()
		}
		next[key] = sample
	}
	r.stores.Store(s.Name, next)
}

func (r *placementRates) effective(s *workercore.NodeModelStore, m workercore.NodeModelStoreModel, now time.Time) float64 {
	p := r.snapshot(s.Name)[placementStream{s.UID, s.Generation, m.SizeBytes, m.Source, m.Digest}]
	if m.State != workercore.NodeModelStoreModelStateDownloading || p.bytes != m.DownloadedBytes || now.Before(p.at) || now.Sub(p.at) > 90*time.Second {
		return 0
	}
	// The configured limit is an upper bound, never a throughput sample. Zero is unlimited.
	limit := s.Spec.Download.BytesPerSecond
	if limit == 0 {
		return p.rate
	}
	return min(p.rate, float64(limit))
}

// Observe binding without filtering Pod events or predicting scheduler feasibility.
func placementBinding(logger logr.Logger) ctrlpredicate.Predicate {
	return ctrlpredicate.Funcs{UpdateFunc: func(e ctrlevent.UpdateEvent) bool {
		old, ok := e.ObjectOld.(*core.Pod)
		pod, bound := e.ObjectNew.(*core.Pod)
		if !ok || !bound || old.Spec.NodeName != "" || pod.Spec.NodeName == "" {
			return true
		}
		if !slices.ContainsFunc(pod.Spec.Volumes, func(v core.Volume) bool { return v.CSI != nil && v.CSI.Driver == modelstore.DriverName }) {
			return true
		}
		scores := map[string]int32{}
		if a := pod.Spec.Affinity; a != nil && a.NodeAffinity != nil {
			for _, term := range a.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution {
				expr := term.Preference.MatchExpressions
				if len(expr) == 1 && len(term.Preference.MatchFields) == 0 && expr[0].Key == core.LabelHostname && expr[0].Operator == core.NodeSelectorOpIn {
					for _, host := range expr[0].Values {
						scores[host] += term.Weight
					}
				}
			}
		}
		logger.Info("Pod placement observed", "pod", ctrlcli.ObjectKeyFromObject(pod), "uid", pod.UID,
			"preferredHostnameScores", scores, "actualNode", pod.Spec.NodeName)
		return true
	}}
}
