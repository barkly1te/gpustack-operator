package worker

import (
	"os"
	"slices"
	"strings"

	"github.com/distribution/reference"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/modelstore"
)

type instanceSSHMode string

const (
	sshSidecar      instanceSSHMode = "sidecar"
	sshDisabled     instanceSSHMode = "disabled"
	sshStudentImage instanceSSHMode = "student-image"
	sshMapped       instanceSSHMode = "mapped"
	sshContainer    instanceSSHMode = "container"

	instanceSSHRegistryEnv = "GPUSTACK_INSTANCE_SSH_REGISTRY"
	instanceSSHRuntimeEnv  = "GPUSTACK_INSTANCE_SSH_RUNTIME"
	instanceSSHPVCEnv      = "GPUSTACK_INSTANCE_SSH_PVC"
	instanceSSHExecutable  = "/run/kb310-bin/kb310-ssh"
)

// Select the same SSH path at admission and Pod creation. The server can supply
// a key reference even when the user disabled SSH and removed TCP port 22.
func instanceSSHModeFor(spec *workercore.InstanceSpec) instanceSSHMode {
	if studentRepository.MatchString(spec.Image) {
		return sshStudentImage
	}
	registry := os.Getenv(instanceSSHRegistryEnv)
	if registry == "" || !strings.HasPrefix(spec.Image, registry+"/") {
		return sshSidecar
	}
	if !slices.ContainsFunc(spec.Ports, isInstanceSSHPort) {
		return sshDisabled
	}
	if spec.Volume.Persistent != nil && spec.Volume.Ephemeral == nil {
		if os.Getenv(instanceSSHPVCEnv) != string(sshContainer) {
			return sshSidecar
		}
		return sshContainer
	}
	return sshMapped
}

func isInstanceSSHPort(port workercore.InstancePort) bool {
	return port.Port == 22 && port.Protocol == core.ProtocolTCP
}

func validateInstanceSSHImages(image string) *field.Error {
	registry := os.Getenv(instanceSSHRegistryEnv)
	source, err := reference.ParseNormalizedNamed(image)
	if modelstore.ValidateRegistryExportAuthHost(registry) != nil || err != nil || reference.Domain(source) != registry {
		return field.Forbidden(field.NewPath("spec.image"), "SSH requires a valid image in the configured registry")
	}
	// Never apply registry redirects or accept an annotated tag for the installer.
	runtime := os.Getenv(instanceSSHRuntimeEnv)
	ref, err := reference.ParseNormalizedNamed(runtime)
	pinned, ok := ref.(reference.Canonical)
	if err != nil || !ok || reference.Domain(ref) != registry || pinned.Digest().Algorithm() != "sha256" ||
		runtime != ref.Name()+"@"+pinned.Digest().String() {
		return field.Forbidden(field.NewPath("spec.image"), "SSH runtime requires a same-registry SHA-256 digest")
	}
	return nil
}

func validateInstanceSSHPorts(ports []workercore.InstancePort) *field.Error {
	seen := make(map[string]struct{}, len(ports))
	for i, p := range ports {
		key := getPortName(p)
		path := field.NewPath("spec.ports").Index(i)
		if p.Port < 1 || p.Port > 65535 || p.Port == studentSSHPort || (p.Port == 22 && !isInstanceSSHPort(p)) {
			return field.Invalid(path, p.Port, "use TCP 22 for SSH and leave port 2222 reserved")
		}
		if p.Protocol != core.ProtocolTCP && p.Protocol != core.ProtocolUDP && p.Protocol != core.ProtocolSCTP {
			return field.Invalid(path, p.Protocol, "unsupported port protocol")
		}
		if _, duplicate := seen[key]; duplicate {
			return field.Duplicate(path, key)
		}
		seen[key] = struct{}{}
	}
	return nil
}

func validateInstanceSSHWorkspace(volume workercore.InstanceVolume) *field.Error {
	if volume.Persistent != nil {
		if volume.Ephemeral != nil || len(validation.IsDNS1123Subdomain(volume.Persistent.Name)) != 0 {
			return field.Forbidden(field.NewPath("spec.volume"), "SSH requires a single local claim name")
		}
	} else if volume.Ephemeral == nil || volume.Ephemeral.Capacity.Sign() <= 0 {
		return field.Forbidden(field.NewPath("spec.volume"), "SSH requires a bounded workspace")
	}
	return nil
}

// Read the actual port mapping so a policy rollout leaves running Pods reachable.
func podServesInstanceSSH(pod *core.Pod) bool {
	for i := range pod.Spec.Containers {
		container := &pod.Spec.Containers[i]
		if container.Name == "main" {
			for _, port := range container.Ports {
				if port.Name == "tcp-22" && port.Protocol == core.ProtocolTCP && port.ContainerPort == studentSSHPort {
					return true
				}
			}
		}
	}
	return false
}

// Only the installer writes the tool volume. It gets no keys, user data, GPU
// requests, application environment or service account token.
func configureInstanceSSHRuntime(pod *core.Pod, mode instanceSSHMode) {
	const volume = "instance-ssh-runtime"
	size := resource.MustParse("64Mi")
	pod.Spec.Volumes = append(pod.Spec.Volumes, core.Volume{
		Name: volume,
		VolumeSource: core.VolumeSource{
			EmptyDir: &core.EmptyDirVolumeSource{SizeLimit: &size},
		},
	})
	pod.Spec.InitContainers = append(pod.Spec.InitContainers, core.Container{
		Name:            volume,
		Image:           os.Getenv(instanceSSHRuntimeEnv),
		ImagePullPolicy: core.PullIfNotPresent,
		Command:         []string{"/kb310-ssh", "install"},
		Env:             []core.EnvVar{{Name: "NVIDIA_VISIBLE_DEVICES", Value: "void"}},
		SecurityContext: &core.SecurityContext{
			Privileged:               ptr.To(false),
			AllowPrivilegeEscalation: ptr.To(false),
			ReadOnlyRootFilesystem:   ptr.To(true),
			Capabilities:             &core.Capabilities{Drop: []core.Capability{"ALL"}},
		},
		Resources: core.ResourceRequirements{
			Limits: core.ResourceList{
				core.ResourceCPU:              resource.MustParse("100m"),
				core.ResourceMemory:           size,
				core.ResourceEphemeralStorage: size,
			},
		},
		VolumeMounts: []core.VolumeMount{{Name: volume, MountPath: "/stage"}},
	})
	main := &pod.Spec.Containers[0]
	main.VolumeMounts = append(main.VolumeMounts, core.VolumeMount{
		Name: volume, MountPath: "/run/kb310-bin", ReadOnly: true,
	})
	if slices.Equal(main.Command, []string{"tail", "-f", "/dev/null"}) {
		main.Command = []string{instanceSSHExecutable, "serve", string(mode)}
		return
	}
	// Preserve the image entrypoint or the user's program, including Python setup.
	main.Lifecycle = &core.Lifecycle{PostStart: &core.LifecycleHandler{
		Exec: &core.ExecAction{Command: []string{instanceSSHExecutable, "start", string(mode)}},
	}}
}
