package worker

import (
	"os"
	"path"
	"regexp"
	"slices"
	"strings"

	"github.com/distribution/reference"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/worker/systemdisk"
)

// SystemDiskClaimPrefix reserves PVCs owned exclusively by the runtime.
const SystemDiskClaimPrefix = "gs-system-"

const studentSSHPort int32 = 2222

var (
	// Reserve the repository even when the feature is disabled or a digest was revoked.
	studentRepository = regexp.MustCompile(`(^|/)student/pytorch-dev([:@]|$)`)
	studentImage      = regexp.MustCompile(`^[^/]+/student/pytorch-dev@sha256:[0-9a-f]{64}$`)
	studentNamespace  = regexp.MustCompile(`^gpustack-user-[1-9][0-9]*$`)
)

// A disk is never a user-requested volume, even on a non-SSH instance or
// when the disk runtime is disabled. Check both admission and Pod rendering.
func validateReservedDiskInputs(spec *workercore.InstanceSpec) *field.Error {
	const mount = systemdisk.Transport
	conflicts := func(p string) bool {
		if p == "" {
			return false
		}
		p = path.Clean("/" + p)
		return p == "/" || p == mount || strings.HasPrefix(p, mount+"/")
	}
	reserved := func(ref *core.LocalObjectReference) bool {
		return ref != nil && strings.HasPrefix(ref.Name, SystemDiskClaimPrefix)
	}
	if reserved(spec.Volume.Persistent) {
		return field.Forbidden(field.NewPath("spec.volume.persistent.name"), "reserved system disk claim")
	}
	if conflicts(spec.VolumeMount) {
		return field.Forbidden(field.NewPath("spec.volumeMount"), "reserved system disk path")
	}
	for i := range spec.AdditionalVolumes {
		v := &spec.AdditionalVolumes[i]
		p := field.NewPath("spec.additionalVolumes").Index(i)
		if reserved(v.Persistent) {
			return field.Forbidden(p.Child("persistent", "name"), "reserved system disk claim")
		}
		if conflicts(v.MountPath) {
			return field.Forbidden(p.Child("mountPath"), "reserved system disk path")
		}
	}
	for i := range spec.Env {
		if spec.Env[i].Name == systemdisk.Descriptor {
			return field.Forbidden(field.NewPath("spec.env").Index(i).Child("name"), "reserved system disk descriptor")
		}
	}
	return nil
}

// ValidateStudentRoot protects private disks and checks both in-container SSH paths.
func ValidateStudentRoot(inst *workercore.Instance) *field.Error {
	if denied := validateReservedDiskInputs(&inst.Spec); denied != nil {
		return denied
	}
	spec := &inst.Spec
	mode := instanceSSHModeFor(spec)
	switch mode {
	case sshSidecar, sshDisabled:
		return nil
	case sshStudentImage:
		_, err := reference.Parse(spec.Image)
		if err != nil || !studentImage.MatchString(spec.Image) ||
			!slices.Contains(strings.Split(os.Getenv("GPUSTACK_STUDENT_ROOT_IMAGE"), ","), spec.Image) {
			return field.Forbidden(field.NewPath("spec.image"), "student image requires an approved registry and SHA-256 digest")
		}
		if len(spec.Command) != 0 || len(spec.Env) != 0 {
			return field.Forbidden(field.NewPath("spec"), "student root requires the image entrypoint and environment")
		}
		if len(spec.Ports) != 1 || !isInstanceSSHPort(spec.Ports[0]) || spec.Ports[0].Name != "SSH" {
			return field.Forbidden(field.NewPath("spec.ports"), "student root requires only SSH on TCP port 22")
		}
		if spec.Volume.Persistent != nil {
			return field.Forbidden(field.NewPath("spec.volume"), "student image requires an ephemeral workspace")
		}
	case sshMapped, sshContainer:
		if denied := validateInstanceSSHImages(spec.Image); denied != nil {
			return denied
		}
		if denied := validateInstanceSSHPorts(spec.Ports); denied != nil {
			return denied
		}
	}
	scope := os.Getenv("GPUSTACK_STUDENT_ROOT_NAMESPACES")
	if !studentNamespace.MatchString(inst.Namespace) ||
		(scope != "all-personal" && (mode != sshStudentImage || !slices.Contains(strings.Split(scope, ","), inst.Namespace))) {
		return field.Forbidden(field.NewPath("metadata.namespace"), "student root is disabled for this namespace")
	}
	switch {
	case spec.Privileged:
		return field.Forbidden(field.NewPath("spec.privileged"), "student root requires an unprivileged container")
	case spec.SSHPublicKey == nil || spec.SSHPublicKey.Name != inst.Name || inst.Name == "":
		return field.Forbidden(field.NewPath("spec.sshPublicKey"), "student root requires the instance's own key")
	case spec.VolumeMount != "/workspace" || len(spec.AdditionalVolumes) != 0:
		return field.Forbidden(field.NewPath("spec.volume"), "student root requires only a /workspace mount")
	}
	if denied := validateInstanceSSHWorkspace(spec.Volume); denied != nil {
		return denied
	}
	res := spec.Resources
	// The mutating webhook sizes CPU, RAM and local storage only on a running request.
	if !spec.Stop && (res == nil || res.CPU.Sign() <= 0 || res.RAM.Sign() <= 0 || res.LocalStorage.Sign() <= 0) {
		return field.Required(field.NewPath("spec.resources"), "student root requires CPU, RAM and local storage limits")
	}
	if res != nil && (res.AcceleratorPartitionedProfile != "" || res.AcceleratorSlicedMemoryPercentage != 0 ||
		res.AcceleratorSlicedCoresPercentage != 0 || (res.Interface != nil && !res.Interface.IsZero()) ||
		(res.Accelerator != nil && (res.Accelerator.Sign() < 0 || res.Accelerator.CmpInt64(res.Accelerator.Value()) != 0))) {
		return field.Forbidden(field.NewPath("spec.resources"), "student root supports CPU or whole cards without RDMA")
	}
	return nil
}

// configureStudentPod confines the login to main. PVC compatibility requires
// explicit opt-in because it retains the runtime's default user namespace.
func configureStudentPod(pod *core.Pod, hasAccelerator bool, mode instanceSSHMode) {
	spec := &pod.Spec
	if mode != sshContainer {
		spec.HostUsers = ptr.To(false)
	}
	spec.HostIPC = false
	spec.HostPID = false
	spec.HostNetwork = false
	spec.ShareProcessNamespace = ptr.To(false)
	spec.AutomountServiceAccountToken = ptr.To(false)
	spec.SecurityContext = &core.PodSecurityContext{
		SeccompProfile: &core.SeccompProfile{Type: core.SeccompProfileTypeRuntimeDefault},
	}
	main := &spec.Containers[0]
	main.SecurityContext = &core.SecurityContext{
		RunAsUser:                ptr.To[int64](0),
		RunAsGroup:               ptr.To[int64](0),
		Privileged:               ptr.To(false),
		AllowPrivilegeEscalation: ptr.To(false),
		Capabilities: &core.Capabilities{
			Drop: []core.Capability{"ALL"},
			Add: []core.Capability{
				"CHOWN", "DAC_OVERRIDE", "FOWNER", "FSETID", "KILL",
				"SETGID", "SETUID", "SETPCAP", "SYS_CHROOT", "AUDIT_WRITE",
			},
		},
	}
	if mode == sshStudentImage {
		main.Env = []core.EnvVar{{Name: "GPUSTACK_STUDENT_ROOT", Value: "1"}}
	} else {
		// Only the device plugin can supply a GPU assignment.
		main.Env = slices.DeleteFunc(main.Env, func(e core.EnvVar) bool { return e.Name == "NVIDIA_VISIBLE_DEVICES" })
		configureInstanceSSHRuntime(pod, mode)
	}
	if !hasAccelerator {
		// CUDA base images may default to making every device visible.
		main.Env = append(main.Env, core.EnvVar{Name: "NVIDIA_VISIBLE_DEVICES", Value: "void"})
	}
	for i := range main.Ports {
		if main.Ports[i].ContainerPort == 22 && main.Ports[i].Protocol == core.ProtocolTCP {
			main.Ports[i].ContainerPort = studentSSHPort
		}
	}
	main.ReadinessProbe = &core.Probe{
		ProbeHandler: core.ProbeHandler{
			TCPSocket: &core.TCPSocketAction{Port: intstr.FromInt32(studentSSHPort)},
		},
		PeriodSeconds: 5,
	}
	// Project only the public keys and keep the directory mount for key rotation.
	for i := range spec.Volumes {
		if spec.Volumes[i].Name == "sshd-authorized-keys" {
			spec.Volumes[i].Secret.Items = []core.KeyToPath{{Key: "authorized_keys", Path: "authorized_keys"}}
		}
	}
	shmLimit := min(main.Resources.Limits.Memory().Value()/2, 4<<30)
	spec.Volumes = append(spec.Volumes, core.Volume{
		Name: "shm",
		VolumeSource: core.VolumeSource{
			EmptyDir: &core.EmptyDirVolumeSource{
				Medium:    core.StorageMediumMemory,
				SizeLimit: resource.NewQuantity(shmLimit, resource.BinarySI),
			},
		},
	})
	main.VolumeMounts = append(main.VolumeMounts,
		core.VolumeMount{Name: "sshd-authorized-keys", MountPath: "/var/run/sshd-authorized-keys", ReadOnly: true},
		core.VolumeMount{Name: "shm", MountPath: "/dev/shm"},
	)
}
