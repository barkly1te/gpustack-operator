package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	storage "k8s.io/api/storage/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/utils/ctrlclix"
	"gpustack.ai/gpustack/pkg/worker/systemdisk"
)

const (
	originEnv       = "GPUSTACK_SYSTEM_DISK_ORIGIN"
	diskPin         = "gpustack.ai/system-disk-uid"
	diskCreating    = "gpustack.ai/creating-disk"
	diskAttempt     = "gpustack.ai/disk-allocation-id"
	diskRetryAt     = "gpustack.ai/disk-retry-at"
	diskRejected    = "gpustack.ai/rejected-disk"
	diskUnallocated = "gpustack.ai/unallocated-disk"
	diskOwner       = "gpustack.ai/system-disk-owner"
	diskOrigin      = "gpustack.ai/system-disk-origin"
	diskStorage     = "GPUSTACK_SYSTEM_DISK_STORAGE_CLASS"
	diskRequest     = "GPUSTACK_SYSTEM_DISK_REQUEST"
	diskRuntime     = "GPUSTACK_SYSTEM_DISK_RUNTIME"
	diskGPU         = "GPUSTACK_SYSTEM_DISK_ACCELERATOR_RUNTIME"
	diskVolume      = "private-system-disk"
	diskControl     = "private-disk-control"
	diskUnused      = "gpustack.ai/unused-disk"
	diskUnstarted   = "gpustack.ai/disk-before-scheduling"
	diskStopped     = "gpustack.ai/saved-run"
	diskSyncImage   = "GPUSTACK_SYSTEM_DISK_SYNC_IMAGE"
	snapshotClass   = "GPUSTACK_SYSTEM_DISK_SNAPSHOT_CLASS"
	syncName        = "system-disk-sync"
)

func hasSystemDiskOrigin(inst *workercore.Instance) bool {
	for _, e := range inst.Spec.Env {
		if e.Name == originEnv {
			return true
		}
	}
	return false
}

func validSaveConfig() bool {
	image, digest, found := strings.Cut(os.Getenv(diskSyncImage), "@sha256:")
	return found && image != "" && len(digest) == 64 &&
		strings.Trim(digest, "0123456789abcdef") == "" &&
		(os.Getenv(snapshotClass) == "" || len(validation.IsDNS1123Subdomain(os.Getenv(snapshotClass))) == 0)
}

func diskIdentity(inst *workercore.Instance) (*systemdisk.Launch, error) {
	values := map[string]string{}
	duplicate := false
	for _, e := range inst.Spec.Env {
		if e.Name == originEnv || e.Name == "GPUSTACK_ENVIRONMENT_ID" || e.Name == "GPUSTACK_RUN_ID" {
			_, seen := values[e.Name]
			duplicate = duplicate || seen
			values[e.Name] = e.Value
		}
	}
	origin, ok := values[originEnv]
	if !ok && inst.Annotations[diskPin] == "" {
		return nil, nil
	}
	_, base, pinned := strings.Cut(inst.Spec.Image, "@")
	if !ok || !pinned || duplicate || !studentNamespace.MatchString(inst.Namespace) {
		return nil, errors.New("invalid private system disk identity")
	}
	launch := &systemdisk.Launch{
		Disk: systemdisk.Disk{
			Owner:       inst.Namespace,
			Environment: values["GPUSTACK_ENVIRONMENT_ID"], Origin: origin, Base: base, ClaimUID: "pending",
		},
		Run: values["GPUSTACK_RUN_ID"],
	}
	if err := launch.Validate(); err != nil {
		return nil, err
	}
	return launch, nil
}

// New claims always request 50 GiB. Changing this setting cannot resize an
// existing claim or prevent the worker from reusing a pinned legacy claim.
func newDiskRequest() (resource.Quantity, error) {
	want := resource.MustParse("50Gi")
	request, err := resource.ParseQuantity(os.Getenv(diskRequest))
	if err != nil || request.Cmp(want) != 0 {
		return resource.Quantity{}, errors.New("new system disks require a storage request of 50 GiB")
	}
	return want, nil
}

// ValidateSystemDisk runs both at admission and at Pod creation. The Server
// supplies the three IDs. Workload instructions cannot choose the CSI mount.
func ValidateSystemDisk(inst *workercore.Instance) *field.Error {
	fail := func(message string) *field.Error { return field.Forbidden(field.NewPath("spec"), message) }
	launch, err := diskIdentity(inst)
	if err != nil {
		return fail(err.Error())
	}
	if launch == nil {
		return nil
	}
	spec := inst.Spec
	mode := instanceSSHModeFor(&spec)
	if spec.Privileged || len(spec.AdditionalVolumes) > 0 || spec.VolumeMount != "/workspace" ||
		spec.Volume.Persistent == nil || spec.Volume.Ephemeral != nil || (mode != sshDisabled && mode != sshContainer) {
		return fail("private disk requires a single personal workspace and a supported unprivileged runtime")
	}
	if denied := validateInstanceSSHImages(spec.Image); denied != nil {
		return denied
	}
	if os.Getenv("GPUSTACK_STUDENT_ROOT_NAMESPACES") != "all-personal" {
		return fail("personal namespace policy required")
	}
	runtimeName := os.Getenv(diskRuntime)
	if spec.Resources != nil && spec.Resources.Accelerator != nil && spec.Resources.Accelerator.Sign() > 0 {
		runtimeName = os.Getenv(diskGPU)
	}
	if inst.Annotations[diskPin] == "" {
		if _, err = newDiskRequest(); err != nil {
			return fail(err.Error())
		}
	}
	if !validSaveConfig() || len(validation.IsDNS1123Subdomain(os.Getenv(diskStorage))) > 0 ||
		len(validation.IsDNS1123Subdomain(runtimeName)) > 0 {
		return fail("private disk storage or runtime not configured")
	}
	return nil
}

// ImmutableSystemDisk prevents reparenting or silently disabling an attached
// environment. Resource requests and the per-start run ID may change.
func ImmutableSystemDisk(old, updated *workercore.Instance) *field.Error {
	a, ea := diskIdentity(old)
	b, eb := diskIdentity(updated)
	if ea != nil || eb != nil || (a == nil) != (b == nil) || (a != nil && b != nil && a.Disk != b.Disk) ||
		(old.Annotations[diskPin] != "" && old.Annotations[diskPin] != updated.Annotations[diskPin]) {
		return field.Forbidden(field.NewPath("spec"), "cannot replace a private system disk")
	}
	return nil
}

func matchesDisk(pvc *core.PersistentVolumeClaim, inst *workercore.Instance, launch *systemdisk.Launch) bool {
	// Before pinning, only the exact outstanding request can be adopted.
	// Earlier workers persisted the run and owner annotations without a nonce.
	if len(pvc.OwnerReferences) > 0 {
		owner := meta.GetControllerOf(pvc)
		if len(pvc.OwnerReferences) != 1 || owner == nil || owner.UID != inst.UID ||
			owner.Name != inst.Name || owner.Kind != "Instance" || owner.APIVersion != workercore.GroupVersion.String() {
			return false
		}
	}
	pin := inst.Annotations[diskPin]
	if pin == "" {
		attempt := inst.Annotations[diskAttempt]
		if inst.Annotations[diskCreating] != launch.Run || attempt != pvc.Annotations[diskAttempt] ||
			(attempt != "" && len(pvc.OwnerReferences) == 0) {
			return false
		}
	}
	return pvc.UID != "" && inst.UID != "" && pvc.Name == SystemDiskClaimPrefix+launch.Environment &&
		pvc.Namespace == inst.Namespace && pvc.Annotations[diskOwner] == string(inst.UID) &&
		pvc.Annotations[diskOrigin] == launch.Origin && (pin == "" || pin == string(pvc.UID))
}

var (
	errDiskUnallocated    = errors.New("system disk has never been allocated")
	errDiskAllocating     = errors.New("waiting for the original system disk allocation to be confirmed")
	errDiskQuota          = errors.New("system disk quota exceeded")
	errDiskForbidden      = errors.New("system disk allocation denied")
	errDiskRequestChanged = errors.New("system disk allocation changed")
)

type diskThrottleError struct{ delay time.Duration }

func (*diskThrottleError) Error() string { return "system disk allocation rate limited" }

// A new run may allocate for the first time only after cancellation of a
// verified unallocated launch. A pinned claim can never regain this grant.
func firstDiskAllocation(inst *workercore.Instance, l *systemdisk.Launch) bool {
	return inst.UID != "" && inst.Annotations[diskPin] == "" && inst.Annotations[diskUnused] == "" &&
		inst.Annotations[diskUnstarted] == "" && inst.Status.Phase != InstancePhaseReady &&
		((l.Run == l.Origin && inst.Annotations[diskStopped] == "") || inst.Annotations[diskUnallocated] == l.Origin)
}

// Retry only idempotent operations. A PVC Create timeout remains ambiguous.
func retryDiskAPI(ctx context.Context, attempts int, call func() error) error {
	for delay := 50 * time.Millisecond; ; delay *= 2 {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := call()
		attempts--
		if attempts == 0 || !transientDiskAPIError(err) {
			return err
		}
		// Hand long delays back to the work queue so other Instances can run.
		after := diskAPIDelay(err)
		if after > time.Second {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(max(delay, after)):
		}
	}
}

func diskAPIDelay(err error) time.Duration {
	seconds, _ := kerrors.SuggestsClientDelay(err)
	return time.Duration(seconds) * time.Second
}

func transientDiskAPIError(err error) bool {
	return kerrors.IsConflict(err) || kerrors.IsTooManyRequests(err) || kerrors.IsServiceUnavailable(err) ||
		kerrors.IsInternalError(err) || kerrors.IsServerTimeout(err) || kerrors.IsTimeout(err)
}

type diskRejection struct {
	uid          types.UID
	run, attempt string
	reason       error
}

// Keep an explicit rejection across reconciliation attempts if the API stays
// unavailable. On process loss only the durable creation intent remains.
func (r *InstanceReconciler) rejectDiskAllocation(ctx context.Context, inst *workercore.Instance, run string, reason error) error {
	rejected := diskRejection{uid: inst.UID, run: run, attempt: inst.Annotations[diskAttempt], reason: reason}
	r.pendingDiskRejections.Store(ctrlcli.ObjectKeyFromObject(inst), rejected)
	return r.recordDiskRejection(ctx, inst, rejected)
}

func (r *InstanceReconciler) recordDiskRejection(ctx context.Context, inst *workercore.Instance, rejected diskRejection) error {
	key := ctrlcli.ObjectKeyFromObject(inst)
	err := retryDiskAPI(ctx, 3, func() error {
		current := new(workercore.Instance)
		if err := r.APIReader.Get(ctx, key, current); err != nil {
			return err
		}
		launch, err := diskIdentity(current)
		if err != nil || launch == nil || launch.Run != rejected.run || current.UID != rejected.uid ||
			current.Annotations[diskCreating] != rejected.run || current.Annotations[diskPin] != "" ||
			rejected.attempt == "" || current.Annotations[diskAttempt] != rejected.attempt {
			return errDiskRequestChanged
		}
		delete(current.Annotations, diskCreating)
		delete(current.Annotations, diskAttempt)
		var limited *diskThrottleError
		switch {
		case errors.As(rejected.reason, &limited):
			current.Annotations[diskRetryAt] = time.Now().Add(limited.delay).UTC().Format(time.RFC3339Nano)
		case errors.Is(rejected.reason, errDiskQuota):
			current.Annotations[diskRejected] = "quota"
		default:
			current.Annotations[diskRejected] = "forbidden"
		}
		if err := r.Client.Update(ctx, current); err != nil {
			return err
		}
		*inst = *current
		return nil
	})
	if err == nil || errors.Is(err, errDiskRequestChanged) || kerrors.IsNotFound(err) {
		r.pendingDiskRejections.CompareAndDelete(key, rejected)
	}
	return err
}

func (r *InstanceReconciler) diskClaim(ctx context.Context,
	inst *workercore.Instance, launch *systemdisk.Launch,
) (*core.PersistentVolumeClaim, error) {
	return r.resolveDiskClaim(ctx, inst, launch, !inst.Spec.Stop)
}

func (r *InstanceReconciler) resolveDiskClaim(ctx context.Context,
	inst *workercore.Instance, launch *systemdisk.Launch, allocate bool,
) (*core.PersistentVolumeClaim, error) {
	key := ctrlcli.ObjectKey{Namespace: inst.Namespace, Name: SystemDiskClaimPrefix + launch.Environment}
	pvc := new(core.PersistentVolumeClaim)
	class := os.Getenv(diskStorage)
	err := r.APIReader.Get(ctx, key, pvc)
	if kerrors.IsNotFound(err) {
		if !firstDiskAllocation(inst, launch) {
			return nil, errors.New("original system disk not found")
		}
		if inst.Annotations[diskCreating] != "" {
			return nil, errDiskAllocating
		}
		if !allocate {
			return nil, errDiskUnallocated
		}
		// Events and controller restarts may run before RequeueAfter expires.
		// Stop and deletion stay independent of this delay.
		if deadline := inst.Annotations[diskRetryAt]; deadline != "" {
			at, parseErr := time.Parse(time.RFC3339Nano, deadline)
			if parseErr != nil {
				return nil, parseErr
			}
			if wait := time.Until(at); wait > 0 {
				return nil, &diskThrottleError{delay: wait}
			}
		}
		switch inst.Annotations[diskRejected] {
		case "quota":
			return nil, errDiskQuota
		case "forbidden":
			return nil, errDiskForbidden
		}
		sc := new(storage.StorageClass)
		if err = r.APIReader.Get(ctx, ctrlcli.ObjectKey{Name: class}, sc); err != nil {
			return nil, err
		}
		if ptr.Deref(sc.ReclaimPolicy, core.PersistentVolumeReclaimDelete) != core.PersistentVolumeReclaimDelete {
			return nil, errors.New("system disks require a delete reclaim policy")
		}
		req, requestErr := newDiskRequest()
		if requestErr != nil {
			return nil, requestErr
		}
		// Provide garbage collection for a late reply even if the Instance
		// disappears. Never let GC own a disk that a Pod can already write.
		owner := meta.NewControllerRef(inst, workercore.SchemeGroupVersionKind("Instance"))
		owner.BlockOwnerDeletion = ptr.To(false)
		attempt := string(uuid.NewUUID())
		pvc.ObjectMeta = meta.ObjectMeta{
			Name: key.Name, Namespace: key.Namespace,
			OwnerReferences: []meta.OwnerReference{*owner},
			Annotations:     map[string]string{diskOwner: string(inst.UID), diskOrigin: launch.Origin, diskAttempt: attempt},
		}
		pvc.Spec = core.PersistentVolumeClaimSpec{
			StorageClassName: ptr.To(class), AccessModes: []core.PersistentVolumeAccessMode{core.ReadWriteOncePod},
			VolumeMode: ptr.To(core.PersistentVolumeFilesystem),
			Resources:  core.VolumeResourceRequirements{Requests: core.ResourceList{core.ResourceStorage: req}},
		}
		// The resource version serializes a stale start with a concurrent
		// cancellation. A stop must observe this intent before accepting an
		// absent claim as proof that no create is in flight.
		if inst.Annotations == nil {
			inst.Annotations = map[string]string{}
		}
		delete(inst.Annotations, diskRetryAt)
		inst.Annotations[diskCreating] = launch.Run
		inst.Annotations[diskAttempt] = attempt
		if err = r.Client.Update(ctx, inst); err != nil {
			return nil, err
		}
		if err = r.Client.Create(ctx, pvc); err != nil {
			if kerrors.IsTooManyRequests(err) {
				seconds, _ := kerrors.SuggestsClientDelay(err)
				limited := &diskThrottleError{delay: time.Duration(max(1, seconds)) * time.Second}
				if clearErr := r.rejectDiskAllocation(ctx, inst, launch.Run, limited); clearErr != nil {
					return nil, clearErr
				}
				return nil, limited
			}
			if kerrors.IsForbidden(err) || kerrors.IsInvalid(err) {
				reason := errDiskForbidden
				if strings.Contains(strings.ToLower(err.Error()), "quota") {
					reason = errDiskQuota
				}
				return nil, errors.Join(reason, r.rejectDiskAllocation(ctx, inst, launch.Run, reason))
			}
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	if !matchesDisk(pvc, inst, launch) || pvc.DeletionTimestamp != nil || pvc.Status.Phase == core.ClaimLost ||
		ptr.Deref(pvc.Spec.StorageClassName, "") != class ||
		ptr.Deref(pvc.Spec.VolumeMode, core.PersistentVolumeFilesystem) != core.PersistentVolumeFilesystem ||
		!slices.Equal(pvc.Spec.AccessModes, []core.PersistentVolumeAccessMode{core.ReadWriteOncePod}) {
		return nil, errors.New("system disk ownership or storage changed")
	}
	if inst.Annotations[diskPin] == "" {
		if !firstDiskAllocation(inst, launch) {
			return nil, errors.New("unverified original system disk")
		}
		if inst.Annotations == nil {
			inst.Annotations = map[string]string{}
		}
		if launch.Run != launch.Origin {
			inst.Annotations[diskUnused] = string(pvc.UID) + ":unused"
		}
		delete(inst.Annotations, diskCreating)
		delete(inst.Annotations, diskAttempt)
		delete(inst.Annotations, diskRejected)
		delete(inst.Annotations, diskUnallocated)
		inst.Annotations[diskPin] = string(pvc.UID)
		inst.Annotations[diskUnstarted] = launch.Run
		if err = r.Client.Update(ctx, inst); err != nil {
			return nil, err
		}
	}
	// Persist the claim UID before retiring the temporary owner. A conflict
	// leaves the launch blocked until both operations have been confirmed.
	if len(pvc.OwnerReferences) > 0 {
		pvc.OwnerReferences = nil
		delete(pvc.Annotations, diskAttempt)
		if err = r.Client.Update(ctx, pvc); err != nil {
			return nil, err
		}
	}
	return pvc, nil
}

func (r *InstanceReconciler) attachSystemDisk(ctx context.Context, inst *workercore.Instance, pod *core.Pod, accelerated bool) error {
	for i := range pod.Spec.Volumes {
		claim := pod.Spec.Volumes[i].PersistentVolumeClaim
		if claim != nil && strings.HasPrefix(claim.ClaimName, SystemDiskClaimPrefix) {
			return errors.New("reserved private system disk claim")
		}
	}
	launch, err := diskIdentity(inst)
	if err != nil || launch == nil {
		return err
	}
	runtimeName := os.Getenv(diskRuntime)
	if accelerated {
		runtimeName = os.Getenv(diskGPU)
	}
	if runtimeName == "" || len(pod.Spec.Containers) != 1 || pod.Spec.Containers[0].Name != "main" || pod.Spec.Containers[0].Image != inst.Spec.Image {
		return errors.New("incompatible private disk runtime")
	}
	pvc, err := r.diskClaim(ctx, inst, launch)
	if err != nil {
		return fmt.Errorf("prepare private disk: %w", err)
	}
	if !validSaveConfig() {
		return errors.New("private disk save configuration required")
	}
	if pvc.Status.Phase == core.ClaimBound {
		w := &modelArtifactWeights{}
		if err = placeModelArtifactClaim(ctx, r.APIReader, pvc.Namespace, pvc.Name, 1, w); err != nil {
			return err
		}
		if w.Blocked {
			return errors.New(w.Message)
		}
		injectModelArtifactAffinity(pod, w.Affinity)
	} else {
		dynamic, lookupErr := modelArtifactClaimBindsOnFirstPod(ctx, r.APIReader, pvc)
		if lookupErr != nil {
			return lookupErr
		}
		if !dynamic || pvc.Spec.VolumeName != "" {
			return errors.New("waiting for private disk binding and node affinity")
		}
	}
	launch.ClaimUID = string(pvc.UID)
	if inst.Annotations[diskStopped] != "" || inst.Annotations[diskUnused] == launch.ClaimUID+":unused" {
		// Retire the last acknowledgement before creating another writer.
		delete(inst.Annotations, diskStopped)
		delete(inst.Annotations, diskNextSnapshot)
		delete(inst.Annotations, diskPreviousSnapshot)
		delete(inst.Annotations, diskFencedPod)
		inst.Annotations[diskUnstarted] = launch.Run
		if inst.Annotations[diskUnused] == launch.ClaimUID+":unused" {
			inst.Annotations[diskUnused] = launch.ClaimUID + ":" + launch.Run
		}
		if err = r.Client.Update(ctx, inst); err != nil {
			return err
		}
	}
	if inst.Annotations[diskUnstarted] == launch.Run {
		pod.Spec.SchedulingGates = append(pod.Spec.SchedulingGates, core.PodSchedulingGate{Name: diskUnstarted})
	}
	launch.Unused = inst.Annotations[diskUnused] == launch.ClaimUID+":"+launch.Run
	descriptor, err := json.Marshal(launch)
	if err != nil {
		return err
	}
	pod.Spec.RuntimeClassName = ptr.To(runtimeName)
	pod.Spec.Volumes = append(pod.Spec.Volumes, core.Volume{
		Name: diskControl, VolumeSource: core.VolumeSource{EmptyDir: &core.EmptyDirVolumeSource{}},
	}, core.Volume{Name: diskVolume, VolumeSource: core.VolumeSource{
		PersistentVolumeClaim: &core.PersistentVolumeClaimVolumeSource{ClaimName: pvc.Name},
	}})
	main := &pod.Spec.Containers[0]
	main.VolumeMounts = append(main.VolumeMounts,
		core.VolumeMount{Name: diskVolume, MountPath: systemdisk.Mount},
		core.VolumeMount{Name: diskControl, MountPath: systemdisk.Control, ReadOnly: true},
	)
	main.Env = append(main.Env, core.EnvVar{Name: systemdisk.Descriptor, Value: string(descriptor)})
	// Only this fixed helper can read the private layout. It runs outside the
	// main container, without a service account token or access to the workspace.
	pod.Spec.AutomountServiceAccountToken = ptr.To(false)
	pod.Spec.ShareProcessNamespace = ptr.To(false)
	pod.Spec.InitContainers = append(pod.Spec.InitContainers, core.Container{
		Name: syncName, Image: os.Getenv(diskSyncImage), Command: []string{"/disk-sync", "wait"},
		RestartPolicy: ptr.To(core.ContainerRestartPolicyAlways),
		VolumeMounts: []core.VolumeMount{
			{Name: diskVolume, MountPath: "/disk", ReadOnly: true},
			{Name: diskControl, MountPath: "/control"},
		},
		Env: []core.EnvVar{
			{Name: "DISK_LAUNCH", Value: string(descriptor)},
			{Name: snapshotClass, Value: os.Getenv(snapshotClass)},
		},
		SecurityContext: &core.SecurityContext{
			RunAsUser:                ptr.To[int64](0),
			ReadOnlyRootFilesystem:   ptr.To(true),
			AllowPrivilegeEscalation: ptr.To(false),
			Capabilities:             &core.Capabilities{Drop: []core.Capability{"ALL"}},
		},
	})
	return nil
}

// Keep a new Pod unschedulable until the API has persisted that this run may
// write. A failed Create therefore cannot be confused with a lost writer.
func (r *InstanceReconciler) allowDiskScheduling(ctx context.Context, inst *workercore.Instance, pod *core.Pod) error {
	gate := core.PodSchedulingGate{Name: diskUnstarted}
	if !slices.Contains(pod.Spec.SchedulingGates, gate) {
		return nil
	}
	launch, err := diskIdentity(inst)
	if err != nil || launch == nil || !meta.IsControlledBy(pod, inst) || inst.Spec.Stop || pod.Spec.NodeName != "" {
		return errors.New("unexpected private disk scheduling gate")
	}
	launch.ClaimUID = inst.Annotations[diskPin]
	if !podMatchesLaunch(pod, launch, SystemDiskClaimPrefix+launch.Environment) {
		return errors.New("private disk launch changed before scheduling")
	}
	if inst.Annotations[diskUnstarted] != "" {
		if inst.Annotations[diskUnstarted] != launch.Run {
			return errors.New("unconfirmed private disk launch")
		}
		delete(inst.Annotations, diskUnstarted)
		if err = r.Client.Update(ctx, inst); err != nil {
			return err
		}
	}
	pod.Spec.SchedulingGates = slices.DeleteFunc(pod.Spec.SchedulingGates, func(g core.PodSchedulingGate) bool { return g == gate })
	return r.Client.Update(ctx, pod)
}

// Allow kubelet to stop the main process and detach its writable filesystem.
// A forced deletion could admit a new writer before the old Pod is gone.
func (r *InstanceReconciler) deleteBackingPod(ctx context.Context, inst *workercore.Instance, pod *core.Pod) error {
	if inst.Annotations[diskPin] != "" {
		return r.Client.Delete(ctx, pod, ctrlcli.Preconditions{UID: &pod.UID})
	}
	return r.Client.Delete(ctx, pod, ctrlclix.Terminated)
}

// Only the Instance deletion path calls this, after Pod removal. A stop,
// configuration change or missing claim must never delete another disk.
func (r *InstanceReconciler) deleteSystemDisk(ctx context.Context, inst *workercore.Instance) (bool, error) {
	if inst.DeletionTimestamp == nil {
		return false, errors.New("a stop must retain the system disk")
	}
	launch, err := diskIdentity(inst)
	if err != nil || launch == nil {
		return false, err
	}
	pvc := new(core.PersistentVolumeClaim)
	key := ctrlcli.ObjectKey{Namespace: inst.Namespace, Name: SystemDiskClaimPrefix + launch.Environment}
	if err = r.APIReader.Get(ctx, key, pvc); err != nil {
		if kerrors.IsNotFound(err) && inst.Annotations[diskCreating] != "" {
			// A timed out request can still commit. Retain the finalizer.
			return true, nil
		}
		return false, ctrlcli.IgnoreNotFound(err)
	}
	if !matchesDisk(pvc, inst, launch) {
		return false, errors.New("refusing to remove foreign system disk")
	}
	if inst.Annotations[diskPin] == "" {
		// Record which UID arrived before requesting deletion. A conflicting
		// update leaves the finalizer and outstanding request in place.
		inst.Annotations[diskPin] = string(pvc.UID)
		delete(inst.Annotations, diskCreating)
		delete(inst.Annotations, diskAttempt)
		return true, r.Client.Update(ctx, inst)
	}
	if pvc.DeletionTimestamp == nil {
		preconditions := ctrlcli.Preconditions{UID: &pvc.UID, ResourceVersion: &pvc.ResourceVersion}
		if err = r.Client.Delete(ctx, pvc, preconditions); err != nil {
			return true, ctrlcli.IgnoreNotFound(err)
		}
	}
	return true, nil
}
