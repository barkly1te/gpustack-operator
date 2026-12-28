package worker

import (
	"slices"
	"sync"
	"time"

	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	kubeletstats "k8s.io/kubelet/pkg/apis/stats/v1alpha1"
	"k8s.io/utils/lru"
	"k8s.io/utils/ptr"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/device"
	"gpustack.ai/gpustack/pkg/devicemanager/detector"
	"gpustack.ai/gpustack/pkg/deviceplugin"
	"gpustack.ai/gpustack/pkg/utils/slicex"
)

// Only the metrics response carries this JSON, never the stored Instance or Pod.
const activityAnnotation = workercore.GroupName + "/activity-v1"

// Activity describes main, not user intent. Missing mainGPUActive means unknown;
// false requires a measured zero on every requested physical card.
type instanceActivity struct {
	PodUID        types.UID      `json:"podUID"`
	NodeName      string         `json:"nodeName"`
	ExpectedCards int64          `json:"expectedCards"`
	Cards         []cardActivity `json:"cards,omitempty"`
	MainGPUActive *bool          `json:"mainGPUActive,omitempty"`
	CPU           counterDelta   `json:"cpuCoreNanoSeconds"`
	IO            counterDelta   `json:"ioSomeStallNanoSeconds"`
}

type cardActivity struct {
	Manufacturer     string    `json:"manufacturer"`
	ID               string    `json:"id"`
	State            string    `json:"state"`
	CardAt           time.Time `json:"cardAt,omitzero"`
	ProcessAt        time.Time `json:"processAt,omitzero"`
	MainCoresPercent *uint32   `json:"mainCoresPercent,omitempty"`
}

type counterDelta struct {
	State string    `json:"state"`
	At    time.Time `json:"at,omitzero"`
	From  time.Time `json:"from,omitzero"`
	Delta *uint64   `json:"delta,omitempty"`
}

type activitySnapshots map[string]*detector.MonitorSnapshot

func currentReading(s *detector.MonitorSnapshot, at, since time.Time) bool {
	return at.After(since) && !at.After(time.Now()) && detector.MonitorSnapshotFresh(
		&detector.MonitorSnapshot{Timestamp: at, PeriodSeconds: s.PeriodSeconds})
}

// Also keep pre-Pod figures out of the existing card totals, without modifying the snapshot.
func (snapshots activitySnapshots) current(manufacturer string, created time.Time) *detector.MonitorSnapshot {
	s := snapshots[manufacturer]
	if s == nil || !currentReading(s, s.Timestamp, created) {
		return nil
	}
	out := *s
	out.Groups = slicex.Filter(s.Groups, func(g device.MetricsGroup) bool {
		return g.Manufacturer == manufacturer && currentReading(s, g.Timestamp, created)
	})
	return &out
}

func (c *cardActivity) measure(s *detector.MonitorSnapshot, uid types.UID, since time.Time) {
	c.State = "missing"
	if s == nil {
		return
	}
	for _, g := range s.Groups {
		if g.Manufacturer != c.Manufacturer {
			continue
		}
		for _, card := range g.Accelerators {
			if card.ID != c.ID {
				continue
			}
			c.CardAt, c.State = g.Timestamp, "unknown"
			if since.IsZero() || card.Unhealthy || card.MigEnabled {
				return
			}
			f, ok := s.Slices.Figures(c.Manufacturer, string(uid), "main", c.ID)
			c.ProcessAt = f.SampledAt
			if !currentReading(s, s.Timestamp, since) || !currentReading(s, c.CardAt, since) ||
				(!c.ProcessAt.IsZero() && !currentReading(s, c.ProcessAt, since)) {
				c.State = "stale"
				return
			}
			// An unaccounted busy card is not evidence of an idle workload.
			v := f.CoresUtilizationPercent
			if ok && !f.OtherRowsOnly && !c.ProcessAt.IsZero() && v != nil && *v <= 100 &&
				(*v > 0 || card.CoresUtilization == 0) {
				c.State, c.MainCoresPercent = "measured", v
			}
			return
		}
	}
}

// Drop init and sidecar work and start a new window after readiness. Probe and
// lifecycle work inside main cannot be subtracted from its container counters.
func workloadSince(pod *core.Pod) time.Time {
	var none time.Time
	usable := slices.ContainsFunc(pod.Spec.Containers, func(c core.Container) bool {
		return c.Name == "main" && c.ReadinessProbe == nil && c.LivenessProbe == nil &&
			c.StartupProbe == nil && c.Lifecycle == nil
	})
	if !usable || pod.CreationTimestamp.IsZero() || pod.Status.Phase != core.PodRunning {
		return none
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name != "main" || !status.Ready || status.State.Running == nil {
			continue
		}
		start := status.State.Running.StartedAt.Time
		for _, cond := range pod.Status.Conditions {
			if cond.Type == core.PodReady && cond.Status == core.ConditionTrue && !start.IsZero() &&
				!start.Before(pod.CreationTimestamp.Time) && !cond.LastTransitionTime.Time.Before(start) {
				return cond.LastTransitionTime.Time
			}
		}
	}
	return none
}

type activityHistory struct {
	mu   sync.Mutex
	last *lru.Cache
}

type counterKey struct {
	uid            types.UID
	ready, started time.Time
	io             bool
}

type counterPoint struct {
	total  uint64
	result counterDelta
}

// Serialize the read/advance pair. Eviction or a long gap requires a new baseline.
func (h *activityHistory) delta(key counterKey, at time.Time, total uint64) counterDelta {
	d := counterDelta{State: "stale", At: at}
	if !at.After(key.ready) || at.Before(key.started) || at.After(time.Now()) ||
		time.Since(at) > detector.MonitorSnapshotMaxAge {
		return d
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.last == nil {
		h.last = lru.New(8192)
	}
	prev, _ := h.last.Get(key)
	p, ok := prev.(counterPoint)
	switch {
	case !ok || at.Sub(p.result.At) > 5*time.Minute:
		d.State = "baseline"
	case at.Equal(p.result.At) && total == p.total:
		return p.result
	case !at.After(p.result.At):
		return d
	case total < p.total:
		d.State = "reset"
	default:
		d.State, d.From, d.Delta = "measured", p.result.At, ptr.To(total-p.total)
	}
	h.last.Add(key, counterPoint{total: total, result: d})
	return d
}

func (h *activityHistory) observe(pod *core.Pod, r *workercore.InstanceResources, grants deviceplugin.PodAllocations,
	snapshots activitySnapshots, stats *kubeletstats.PodStats,
) instanceActivity {
	a := instanceActivity{PodUID: pod.UID, NodeName: pod.Spec.NodeName}
	since := workloadSince(pod)
	if r != nil && r.Accelerator != nil && r.AcceleratorSlicedMemoryPercentage == 0 &&
		r.AcceleratorSlicedCoresPercentage == 0 && r.AcceleratorPartitionedProfile == "" {
		a.ExpectedCards = r.Accelerator.Value()
	}
	seen := make(map[string]bool)
	complete := a.ExpectedCards > 0
	validGrants, busy := true, false
	for _, g := range grants["main"].Devices.Groups {
		for _, grant := range g.Accelerators {
			if grant.Mode != workercore.DeviceAllocationModeExclusive || grant.ID == "" || seen[grant.ID] {
				validGrants = false
				continue
			}
			seen[grant.ID] = true
			c := cardActivity{Manufacturer: g.Manufacturer, ID: grant.ID}
			c.measure(snapshots[g.Manufacturer], pod.UID, since)
			a.Cards = append(a.Cards, c)
			if c.MainCoresPercent == nil {
				complete = false
			} else if *c.MainCoresPercent > 0 {
				busy = true
			}
		}
	}
	if validGrants && (busy || complete && int64(len(seen)) == a.ExpectedCards) {
		a.MainGPUActive = ptr.To(busy)
	}
	a.CPU.State, a.IO.State = "unknown", "unknown"
	if since.IsZero() || stats == nil || stats.PodRef.UID != string(pod.UID) {
		return a
	}
	for _, c := range stats.Containers {
		if c.Name != "main" {
			continue
		}
		key := counterKey{uid: pod.UID, ready: since, started: c.StartTime.Time}
		if c.CPU != nil && c.CPU.UsageCoreNanoSeconds != nil {
			a.CPU = h.delta(key, c.CPU.Time.Time, *c.CPU.UsageCoreNanoSeconds)
		}
		if c.IO != nil && c.IO.PSI != nil {
			key.io = true
			a.IO = h.delta(key, c.IO.Time.Time, c.IO.PSI.Some.Total)
		}
		break
	}
	return a
}
