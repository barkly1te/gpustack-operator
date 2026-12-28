package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/utils/json"
	"gpustack.ai/gpustack/pkg/worker/systemdisk"
)

const (
	pendingGuard         = "gpustack.ai/confirm-unscheduled"
	snapshotPod          = "gpustack.ai/saved-pod"
	snapshotRun          = "gpustack.ai/saved-run"
	diskNextSnapshot     = "gpustack.ai/next-snapshot"
	diskPreviousSnapshot = "gpustack.ai/previous-candidate"
	diskFencedPod        = "gpustack.ai/unused-disk-pod"
)

var (
	errSavePending   = errors.New("waiting for a restorable system disk snapshot")
	errSnapshotLimit = errors.New("waiting to retire a superseded system disk snapshot")
	errUnusedFenced  = errors.New("unused disk launch fenced")
)

// Read the live objects before accepting any previous save or deleting a Pod.
// The stop intent stays in place across transient failures and controller restarts.
func (r *InstanceReconciler) reconcileDiskStop(ctx context.Context, cached *workercore.Instance) (ctrl.Result, error) {
	inst := new(workercore.Instance)
	if err := r.APIReader.Get(ctx, ctrlcli.ObjectKeyFromObject(cached), inst); err != nil {
		return ctrl.Result{}, ctrlcli.IgnoreNotFound(err)
	}
	if inst.UID != cached.UID || !inst.Spec.Stop || inst.DeletionTimestamp != nil {
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	launch, err := diskIdentity(inst)
	if err != nil || launch == nil {
		return ctrl.Result{}, errors.New("invalid stop identity")
	}
	done, saveErr := r.stopDiskPod(ctx, inst, launch)
	if ctx.Err() != nil {
		r.pendingDiskSnapshots.Delete(ctrlcli.ObjectKeyFromObject(inst))
		return ctrl.Result{}, ctx.Err()
	}
	delay := 5 * time.Second
	message := "Waiting for the saved instance to release compute."
	if saveErr != nil {
		delay = max(delay, diskAPIDelay(saveErr))
		message = "System disk save failed. The instance is retained. Check disk space and storage. Retrying."
		switch {
		case errors.Is(saveErr, errSnapshotLimit):
			delay = max(delay, 30*time.Second)
			message = fmt.Sprintf("Two unconfirmed snapshots. Check content and deletion access. Retrying in %d seconds.", delay/time.Second)
			ctrl.LoggerFrom(ctx).V(2).Info("waiting for system disk snapshot cleanup", "reason", saveErr.Error())
		case errors.Is(saveErr, errSavePending) || errors.Is(saveErr, errDiskAllocating):
			message = saveErr.Error()
		default:
			ctrl.LoggerFrom(ctx).Error(saveErr, "system disk stop blocked", "run", launch.Run)
		}
	}
	if done {
		if inst.Status.Phase == InstancePhaseStopped {
			return ctrl.Result{}, nil
		}
		inst.Status = workercore.InstanceStatus{Phase: InstancePhaseStopped}
		return ctrl.Result{}, r.Client.Status().Update(ctx, inst)
	}
	if inst.Status.Phase != InstancePhaseStopping || inst.Status.PhaseMessage != message {
		inst.Status.Phase = InstancePhaseStopping
		inst.Status.PhaseMessage = message
		if err = r.Client.Status().Update(ctx, inst); err != nil {
			r.pendingDiskSnapshots.Delete(ctrlcli.ObjectKeyFromObject(inst))
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: delay}, nil
}

func (r *InstanceReconciler) stopDiskPod(ctx context.Context, inst *workercore.Instance, launch *systemdisk.Launch) (bool, error) {
	key := ctrlcli.ObjectKeyFromObject(inst)
	// Consume the candidate before any operation that can fail. Only a
	// successful observation of an in-progress snapshot can renew it.
	pending, _ := r.pendingDiskSnapshots.LoadAndDelete(key)
	attempt, _ := pending.(pendingDiskSnapshot)
	pod := new(core.Pod)
	err := r.APIReader.Get(ctx, key, pod)
	if kerrors.IsNotFound(err) {
		// Stopping is lookup-only. A successful first claim may need pinning
		// if stop raced with the response, but it must never be provisioned here.
		pvc, claimErr := r.resolveDiskClaim(ctx, inst, launch, false)
		if errors.Is(claimErr, errDiskUnallocated) {
			if inst.Annotations[diskStopped] == launch.Run && inst.Annotations[diskUnallocated] == launch.Origin {
				return true, nil
			}
			if inst.Annotations == nil {
				inst.Annotations = map[string]string{}
			}
			inst.Annotations[diskUnallocated] = launch.Origin
			delete(inst.Annotations, diskRejected)
			delete(inst.Annotations, diskRetryAt)
			return false, r.recordDiskStop(ctx, inst, launch, "")
		}
		if claimErr != nil {
			return false, claimErr
		}
		if inst.Annotations[diskStopped] == launch.Run {
			return true, nil
		}
		if inst.Annotations[diskUnstarted] == launch.Run || inst.Annotations[diskStopped] != "" {
			unused := inst.Annotations[diskUnused]
			if launch.Run == launch.Origin || unused == string(pvc.UID)+":"+launch.Run {
				unused = string(pvc.UID) + ":unused"
			}
			return false, r.recordDiskStop(ctx, inst, launch, unused)
		}
		return false, errors.New("missing Pod without a confirmed stop")
	}
	if err != nil {
		return false, err
	}
	if !meta.IsControlledBy(pod, inst) || pod.UID == "" || pod.ResourceVersion == "" || inst.Annotations[diskPin] == "" {
		return false, errors.New("unverified system disk Pod")
	}
	if pod.DeletionTimestamp != nil && !controllerutil.ContainsFinalizer(pod, pendingGuard) {
		return false, nil
	}
	pvc, err := r.resolveDiskClaim(ctx, inst, launch, false)
	if err != nil {
		return false, err
	}
	launch.ClaimUID = string(pvc.UID)
	if !podMatchesLaunch(pod, launch, pvc.Name) {
		return false, errors.New("system disk Pod changed")
	}
	if pod.Spec.NodeName == "" && len(pod.Status.ContainerStatuses) == 0 && len(pod.Status.InitContainerStatuses) == 0 {
		return false, r.cancelQueuedDisk(ctx, inst, pod, launch)
	}
	// The scheduler can win the race to bind a queued Pod.
	if controllerutil.ContainsFinalizer(pod, pendingGuard) {
		return false, r.releasePendingGuard(ctx, pod)
	}
	preconditions := ctrlcli.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion}
	if inst.Annotations[diskStopped] == launch.Run {
		if inst.Annotations[diskUnused] == launch.ClaimUID+":unused" {
			// A replacement Pod would have a different EmptyDir.
			if inst.Annotations[diskFencedPod] != string(pod.UID) {
				return false, errors.New("unused disk fence belongs to another Pod")
			}
			return false, r.Client.Delete(ctx, pod, preconditions)
		}
		// The controller may have restarted after recording a checkpoint but
		// before deleting its writer. Retire that confirmation before retrying.
		if err = r.invalidateDiskStop(ctx, inst); err != nil {
			return false, err
		}
	}
	launch.Unused = inst.Annotations[diskUnused] == launch.ClaimUID+":"+launch.Run
	unused := ""
	err = r.saveDisk(ctx, inst, pod, pvc, launch, attempt)
	switch {
	case errors.Is(err, errUnusedFenced):
		inst.Annotations[diskFencedPod] = string(pod.UID)
		unused = launch.ClaimUID + ":unused"
	case err != nil:
		return false, err
	}
	if err = r.recordDiskStop(ctx, inst, launch, unused); err != nil {
		return false, err
	}
	if err = ctx.Err(); err != nil {
		return false, err
	}
	err = r.Client.Delete(ctx, pod, preconditions)
	if err != nil && unused == "" {
		// An ambiguous Delete might already have succeeded. Only invalidate
		// if the exact writer is still live, otherwise reconcile the deletion.
		live := new(core.Pod)
		if getErr := r.APIReader.Get(ctx, ctrlcli.ObjectKeyFromObject(pod), live); getErr == nil &&
			live.UID == pod.UID && live.DeletionTimestamp == nil {
			err = errors.Join(err, r.invalidateDiskStop(ctx, inst))
		}
	}
	return false, err
}

func (r *InstanceReconciler) invalidateDiskStop(ctx context.Context, inst *workercore.Instance) error {
	delete(inst.Annotations, diskStopped)
	return r.Client.Update(ctx, inst)
}

// Hold the unassigned Pod until the unused claim is recorded. If the controller
// restarts between deletion and acknowledgement, the evidence is still present.
func (r *InstanceReconciler) cancelQueuedDisk(ctx context.Context, inst *workercore.Instance, pod *core.Pod, l *systemdisk.Launch) error {
	if pod.DeletionTimestamp == nil {
		if controllerutil.AddFinalizer(pod, pendingGuard) {
			if err := r.Client.Update(ctx, pod); err != nil {
				return err
			}
		}
		return r.Client.Delete(ctx, pod, ctrlcli.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion})
	}
	if inst.Annotations[diskStopped] != l.Run {
		unused := ""
		if l.Origin == l.Run || inst.Annotations[diskUnused] == l.ClaimUID+":"+l.Run {
			unused = l.ClaimUID + ":unused"
		}
		if err := r.recordDiskStop(ctx, inst, l, unused); err != nil {
			return err
		}
	}
	return r.releasePendingGuard(ctx, pod)
}

func (r *InstanceReconciler) releasePendingGuard(ctx context.Context, pod *core.Pod) error {
	if controllerutil.RemoveFinalizer(pod, pendingGuard) {
		return ctrlcli.IgnoreNotFound(r.Client.Update(ctx, pod))
	}
	return nil
}

func (r *InstanceReconciler) recordDiskStop(ctx context.Context, inst *workercore.Instance, launch *systemdisk.Launch, unused string) error {
	updated := inst.DeepCopy()
	delete(updated.Annotations, diskUnstarted)
	updated.Annotations[diskStopped] = launch.Run
	// A confirmed checkpoint is never eligible for candidate recycling,
	// even if deleting its writer fails and a fresh save is needed.
	if unused == "" && updated.Annotations[diskPin] != "" && os.Getenv(snapshotClass) != "" {
		delete(updated.Annotations, diskPreviousSnapshot)
		updated.Annotations[diskNextSnapshot] = string(uuid.NewUUID())
	}
	if unused == "" {
		delete(updated.Annotations, diskUnused)
	} else {
		updated.Annotations[diskUnused] = unused
	}
	if err := r.Client.Update(ctx, updated); err != nil {
		return err
	}
	*inst = *updated
	return nil
}

func podMatchesLaunch(pod *core.Pod, l *systemdisk.Launch, claim string) bool {
	mounted := false
	for i := range pod.Spec.Volumes {
		v := &pod.Spec.Volumes[i]
		if v.Name == diskVolume && v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == claim {
			mounted = true
		}
	}
	if !mounted {
		return false
	}
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		if c.Name != "main" {
			continue
		}
		for _, e := range c.Env {
			if e.Name == systemdisk.Descriptor {
				var found systemdisk.Launch
				return json.Unmarshal([]byte(e.Value), &found) == nil && found.Disk == l.Disk && found.Run == l.Run
			}
		}
	}
	return false
}

func snapshotResource(kind string) *unstructured.Unstructured {
	obj := new(unstructured.Unstructured)
	obj.SetGroupVersionKind(schema.GroupVersionKind{Group: "snapshot.storage.k8s.io", Version: "v1", Kind: kind})
	return obj
}

func snapshotField(o *unstructured.Unstructured, path ...string) string {
	value, _, _ := unstructured.NestedString(o.Object, path...)
	return value
}

// An older Pod without the shared cancellation mount may still flush its
// initialized layer. It must never report a successful unused-disk fence.
func hasSharedControl(pod *core.Pod) bool {
	control, main, helper := false, false, false
	for i := range pod.Spec.Volumes {
		v := &pod.Spec.Volumes[i]
		if v.Name == diskControl && v.EmptyDir != nil {
			control = true
		}
	}
	mounts := func(c *core.Container, path string, ro bool) bool {
		for i := range c.VolumeMounts {
			m := &c.VolumeMounts[i]
			if m.Name == diskControl && m.MountPath == path && m.ReadOnly == ro && m.SubPath == "" && m.SubPathExpr == "" {
				return true
			}
		}
		return false
	}
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		if c.Name == "main" {
			main = mounts(c, systemdisk.Control, true)
		}
	}
	for i := range pod.Spec.InitContainers {
		c := &pod.Spec.InitContainers[i]
		if c.Name == syncName {
			helper = mounts(c, "/control", false)
		}
	}
	return control && main && helper
}

// Only a waiting first-use Pod with no evidence of a previous main container
// may request a fence. Pod status alone never authorizes a retry.
func canFenceUnused(pod *core.Pod, l *systemdisk.Launch) bool {
	if l.Run != l.Origin && !l.Unused {
		return false
	}
	for i := range pod.Status.ContainerStatuses {
		c := &pod.Status.ContainerStatuses[i]
		if c.Name == "main" {
			return c.State.Waiting != nil && c.ContainerID == "" && c.RestartCount == 0 &&
				c.LastTerminationState.Terminated == nil && (c.Started == nil || !*c.Started)
		}
	}
	return false
}

func (r *InstanceReconciler) flushDisk(ctx context.Context, pod *core.Pod, l *systemdisk.Launch) error {
	ready := false
	for i := range pod.Status.InitContainerStatuses {
		c := &pod.Status.InitContainerStatuses[i]
		if c.Name == syncName && c.State.Running != nil && c.Ready {
			ready = true
		}
	}
	trusted := false
	for i := range pod.Spec.InitContainers {
		c := &pod.Spec.InitContainers[i]
		if c.Name == syncName && c.Image == os.Getenv(diskSyncImage) {
			for _, env := range c.Env {
				if env.Name == snapshotClass && env.Value == os.Getenv(snapshotClass) {
					trusted = true
				}
			}
		}
	}
	if !ready || !trusted || r.diskExec == nil || !validSaveConfig() {
		return errors.New("missing trusted disk helper")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	op := "flush"
	if canFenceUnused(pod, l) && hasSharedControl(pod) {
		op = "cancel-unused"
	}
	got, err := r.diskExec(ctx, pod, syncName, []string{"/disk-sync", op})
	if err != nil {
		return fmt.Errorf("flush private disk: %w", err)
	}
	if op == "cancel-unused" && got == "unused:"+l.Run+":"+l.ClaimUID && ctx.Err() == nil {
		return errUnusedFenced
	}
	if got != l.Run+":"+l.ClaimUID {
		return errors.New("disk flush result does not match launch")
	}
	return ctx.Err()
}

// A pending handle is local to the controller that submitted the request.
// Losing it (including on restart) costs a fresh checkpoint, never a stale
// acknowledgement. No API write is required to discard a failed attempt.
type pendingDiskSnapshot struct {
	Name string
	UID  types.UID
}

// A snapshot of a previous run is never replaced by a failed save.
func (r *InstanceReconciler) saveDisk(
	ctx context.Context, inst *workercore.Instance, pod *core.Pod, pvc *core.PersistentVolumeClaim, l *systemdisk.Launch,
	attempt pendingDiskSnapshot,
) error {
	if pvc.Status.Phase != core.ClaimBound || pvc.Spec.VolumeName == "" {
		return errors.New("system disk is not bound")
	}
	pv := new(core.PersistentVolume)
	if err := r.APIReader.Get(ctx, ctrlcli.ObjectKey{Name: pvc.Spec.VolumeName}, pv); err != nil {
		return err
	}
	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID != pvc.UID || pv.Spec.CSI == nil || pv.Spec.CSI.VolumeHandle == "" ||
		pv.DeletionTimestamp != nil || pv.Status.Phase != core.VolumeBound {
		return errors.New("system volume changed")
	}
	if err := r.flushDisk(ctx, pod, l); err != nil {
		return err
	}
	// Reopening uses the original, flushed volume. A site can separately
	// require a recoverable checkpoint by selecting a snapshot class.
	if os.Getenv(snapshotClass) == "" {
		return nil
	}
	// Remember the current candidate across retries and controller restarts.
	// A name identifies a snapshot to inspect, never permission to accept it.
	id := inst.Annotations[diskNextSnapshot]
	if id == "" {
		id = l.Run
	}
	key := ctrlcli.ObjectKey{Namespace: inst.Namespace, Name: "gs-save-" + id}
	snap := snapshotResource("VolumeSnapshot")
	if err := r.APIReader.Get(ctx, key, snap); err != nil {
		if kerrors.IsNotFound(err) && attempt.UID == "" {
			return r.createDiskSnapshot(ctx, inst, pod, pvc, l, key.Name)
		}
		return err
	}
	if attempt.UID != "" && (key.Name != attempt.Name || snap.GetUID() != attempt.UID) {
		return errors.New("pending snapshot changed")
	}
	if !matchesDiskSnapshot(snap, inst, pod, pvc, l) || snap.GetDeletionTimestamp() != nil {
		return errors.New("unexpected system disk snapshot")
	}
	ready, _, _ := unstructured.NestedBool(snap.Object, "status", "readyToUse")
	_, failed, _ := unstructured.NestedMap(snap.Object, "status", "error")
	created := snap.GetCreationTimestamp()
	if failed || (!ready && !created.IsZero() && time.Since(created.Time) > 5*time.Minute) {
		if !ready {
			uid, version := snap.GetUID(), snap.GetResourceVersion()
			if err := r.Client.Delete(ctx, snap, ctrlcli.Preconditions{UID: &uid, ResourceVersion: &version}); err != nil {
				return err
			}
		}
		return errors.New("snapshot failed or timed out")
	}
	if !ready {
		if attempt.UID != "" {
			r.pendingDiskSnapshots.Store(ctrlcli.ObjectKeyFromObject(inst), attempt)
		}
		return errSavePending
	}
	if err := r.verifySnapshot(ctx, snap, pv); err != nil {
		if inst.Annotations[diskPreviousSnapshot] != "" {
			return errors.Join(errSnapshotLimit, err)
		}
		return err
	}
	if attempt.UID != "" {
		return nil
	}

	// Verification recovered, but the writer could have changed since the
	// previous attempt. Reserve a fresh name before issuing another Create.
	if err := r.retireDiskCandidate(ctx, inst, pod, pvc, l, snap); err != nil {
		return err
	}
	previous, err := json.Marshal(pendingDiskSnapshot{Name: key.Name, UID: snap.GetUID()})
	if err != nil {
		return err
	}
	id = string(uuid.NewUUID())
	next := inst.DeepCopy()
	next.Annotations[diskPreviousSnapshot] = string(previous)
	next.Annotations[diskNextSnapshot] = id
	if err := r.Client.Update(ctx, next); err != nil {
		return err
	}
	*inst = *next
	return r.createDiskSnapshot(ctx, inst, pod, pvc, l, "gs-save-"+id)
}

func matchesDiskSnapshot(snap *unstructured.Unstructured, inst *workercore.Instance,
	pod *core.Pod, pvc *core.PersistentVolumeClaim, l *systemdisk.Launch,
) bool {
	owner := meta.GetControllerOf(snap)
	a := snap.GetAnnotations()
	return len(snap.GetOwnerReferences()) == 1 && owner != nil && owner.UID == inst.UID &&
		owner.Name == inst.Name && owner.Kind == "Instance" && owner.APIVersion == workercore.GroupVersion.String() &&
		snap.GetUID() != "" && a[snapshotRun] == l.Run && a[diskOrigin] == l.Origin && a[snapshotPod] == string(pod.UID) &&
		a[diskPin] == l.ClaimUID && snapshotField(snap, "spec", "source", "persistentVolumeClaimName") == pvc.Name &&
		snapshotField(snap, "spec", "volumeSnapshotClassName") == os.Getenv(snapshotClass)
}

// Only the superseded, unconfirmed candidate of this writer is expendable.
// Wait for observed deletion before reserving another name. A crash cannot
// increase the two-candidate limit or select a confirmed recovery point.
func (r *InstanceReconciler) retireDiskCandidate(ctx context.Context, inst *workercore.Instance, pod *core.Pod,
	pvc *core.PersistentVolumeClaim, l *systemdisk.Launch, current *unstructured.Unstructured,
) error {
	saved := inst.Annotations[diskPreviousSnapshot]
	if saved == "" {
		return nil
	}
	var old pendingDiskSnapshot
	if json.Unmarshal([]byte(saved), &old) != nil || !strings.HasPrefix(old.Name, "gs-save-") ||
		len(validation.IsDNS1123Subdomain(old.Name)) > 0 || old.UID == "" || old.Name == current.GetName() || old.UID == current.GetUID() {
		return errors.Join(errSnapshotLimit, errors.New("invalid superseded snapshot identity"))
	}
	snap := snapshotResource("VolumeSnapshot")
	if err := r.APIReader.Get(ctx, ctrlcli.ObjectKey{Namespace: inst.Namespace, Name: old.Name}, snap); err != nil {
		if kerrors.IsNotFound(err) {
			return nil
		}
		return errors.Join(errSnapshotLimit, err)
	}
	if snap.GetUID() != old.UID || !matchesDiskSnapshot(snap, inst, pod, pvc, l) || snap.GetResourceVersion() == "" {
		return errors.Join(errSnapshotLimit, errors.New("refusing to retire a changed snapshot"))
	}
	if snap.GetDeletionTimestamp() == nil {
		version := snap.GetResourceVersion()
		if err := r.Client.Delete(ctx, snap, ctrlcli.Preconditions{UID: &old.UID, ResourceVersion: &version}); err != nil {
			return errors.Join(errSnapshotLimit, err)
		}
	}
	return errSnapshotLimit
}

func (r *InstanceReconciler) createDiskSnapshot(ctx context.Context, inst *workercore.Instance, pod *core.Pod,
	pvc *core.PersistentVolumeClaim, l *systemdisk.Launch, name string,
) error {
	snap := snapshotResource("VolumeSnapshot")
	snap.SetNamespace(inst.Namespace)
	snap.SetName(name)
	snap.SetOwnerReferences([]meta.OwnerReference{*meta.NewControllerRef(inst, workercore.SchemeGroupVersionKind("Instance"))})
	snap.SetAnnotations(map[string]string{snapshotRun: l.Run, snapshotPod: string(pod.UID), diskPin: l.ClaimUID, diskOrigin: l.Origin})
	snap.Object["spec"] = map[string]any{
		"volumeSnapshotClassName": os.Getenv(snapshotClass),
		"source":                  map[string]any{"persistentVolumeClaimName": pvc.Name},
	}
	if err := r.Client.Create(ctx, snap); err != nil {
		return err
	}
	if snap.GetUID() == "" {
		return errors.New("missing system snapshot UID")
	}
	r.pendingDiskSnapshots.Store(ctrlcli.ObjectKeyFromObject(inst), pendingDiskSnapshot{Name: name, UID: snap.GetUID()})
	return errSavePending
}

func (r *InstanceReconciler) verifySnapshot(ctx context.Context, snap *unstructured.Unstructured, pv *core.PersistentVolume) error {
	content := snapshotResource("VolumeSnapshotContent")
	name := snapshotField(snap, "status", "boundVolumeSnapshotContentName")
	if name == "" {
		return errors.New("snapshot has no bound content")
	}
	if err := retryDiskAPI(ctx, 2, func() error {
		return r.APIReader.Get(ctx, ctrlcli.ObjectKey{Name: name}, content)
	}); err != nil {
		return err
	}
	ready, _, _ := unstructured.NestedBool(content.Object, "status", "readyToUse")
	if !ready || content.GetDeletionTimestamp() != nil || snapshotField(content, "spec", "deletionPolicy") != "Delete" ||
		snapshotField(content, "spec", "volumeSnapshotRef", "uid") != string(snap.GetUID()) ||
		snapshotField(content, "spec", "source", "volumeHandle") != pv.Spec.CSI.VolumeHandle ||
		snapshotField(content, "spec", "driver") != pv.Spec.CSI.Driver || snapshotField(content, "status", "snapshotHandle") == "" {
		return errors.New("no matching recoverable system disk snapshot")
	}
	return nil
}
