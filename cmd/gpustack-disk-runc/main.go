// Command gpustack-disk-runc is a containerd runc-v2 BinaryName for a
// dedicated RuntimeClass. Only create may initialize the private filesystem.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	"gpustack.ai/gpustack/pkg/worker/systemdisk"
)

// Only the isolated integration build accepts bounded tmpfs fixtures.
var testVolumes = "no"

// Pin the downstream OCI runtime at build time, never from the guest spec.
var runtimeBinary = "/usr/bin/runc"

type object = map[string]json.RawMessage

type diskMounts struct {
	disk, control string
	kept          []json.RawMessage
}

// The private layer and the per-Pod cancellation marker never reach the guest.
// A legacy handler also refuses this layout because its exact mount is absent.
func splitMounts(mounts []json.RawMessage) (diskMounts, error) {
	var out diskMounts
	for _, item := range mounts {
		var m struct {
			Destination, Source, Type string
			Options                   []string
		}
		if err := json.Unmarshal(item, &m); err != nil {
			return diskMounts{}, err
		}
		var target *string
		switch m.Destination {
		case systemdisk.Mount:
			target = &out.disk
		case systemdisk.Control:
			target = &out.control
		default:
			if m.Destination == systemdisk.Transport || strings.HasPrefix(m.Destination, systemdisk.Transport+"/") {
				return diskMounts{}, errors.New("unsupported private disk transport")
			}
			out.kept = append(out.kept, item)
			continue
		}
		if *target != "" || m.Type != "bind" || !filepath.IsAbs(m.Source) || filepath.Clean(m.Source) != m.Source ||
			slices.Contains(m.Options, "ro") != (m.Destination == systemdisk.Control) {
			return diskMounts{}, errors.New("invalid private disk mount")
		}
		*target = m.Source
	}
	return out, nil
}

func rewrite(bundle string) error {
	config := filepath.Join(bundle, "config.json")
	raw, err := os.ReadFile(config)
	if err != nil {
		return err
	}
	var spec object
	var process struct{ Env []string }
	var mounts []json.RawMessage
	if json.Unmarshal(raw, &spec) != nil || json.Unmarshal(spec["process"], &process) != nil || json.Unmarshal(spec["mounts"], &mounts) != nil {
		return errors.New("invalid OCI config")
	}
	transport, err := splitMounts(mounts)
	if err != nil {
		return err
	}
	disk, control := transport.disk, transport.control
	var launch systemdisk.Launch
	found := false
	env := make([]string, 0, len(process.Env))
	for _, s := range process.Env {
		if value, ok := strings.CutPrefix(s, systemdisk.Descriptor+"="); ok {
			if found || json.Unmarshal([]byte(value), &launch) != nil {
				return errors.New("invalid disk descriptor")
			}
			found = true
		} else {
			env = append(env, s)
		}
	}
	// The sandbox and SSH installer run through the same runtime handler.
	if !found && disk == "" && control == "" {
		var annotations map[string]string
		if json.Unmarshal(spec["annotations"], &annotations) == nil &&
			(annotations["io.kubernetes.cri.container-type"] == "sandbox" || annotations["io.kubernetes.cri.container-name"] == "instance-ssh-runtime" ||
				annotations["io.kubernetes.cri.container-name"] == "system-disk-sync") {
			return nil
		}
		return errors.New("missing system disk configuration")
	}
	if !found || disk == "" || control == "" || disk == control {
		return errors.New("private disk, control and descriptor are required")
	}
	if err = systemdisk.CheckFilesystem(disk, testVolumes == "yes"); err != nil {
		return err
	}
	var root struct {
		Path     string
		Readonly bool
	}
	if json.Unmarshal(spec["root"], &root) != nil || root.Readonly || root.Path == "" {
		return errors.New("expected writable image root")
	}
	if !filepath.IsAbs(root.Path) {
		root.Path = filepath.Join(bundle, root.Path)
	}
	upper, err := systemdisk.Prepare(disk, control, launch)
	if err != nil {
		return err
	}
	spec["mounts"], err = json.Marshal(transport.kept)
	if err != nil {
		return err
	}
	var proc object
	if err = json.Unmarshal(spec["process"], &proc); err != nil {
		return err
	}
	if proc["env"], err = json.Marshal(env); err != nil {
		return err
	}
	spec["process"], err = json.Marshal(proc)
	if err != nil {
		return err
	}
	updated, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(bundle, ".disk-config-")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(f.Name()) }()
	_, err = f.Write(updated)
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	// This mount exists only in the shim child and the container. Never
	// propagate it back to the node or mount student content on the host.
	if strings.ContainsAny(root.Path+disk, ",:\\\n") {
		return errors.New("invalid overlay path")
	}
	runtime.LockOSThread()
	if err = unix.Unshare(unix.CLONE_NEWNS); err != nil {
		return err
	}
	if err = unix.Mount("", "/", "", unix.MS_REC|unix.MS_PRIVATE, ""); err != nil {
		return err
	}
	work := filepath.Join(filepath.Dir(upper), "work")
	options := "lowerdir=" + root.Path + ",upperdir=" + upper + ",workdir=" + work + ",index=off,metacopy=off,redirect_dir=off"
	if err = unix.Mount("overlay", root.Path, "overlay", unix.MS_NODEV, options); err != nil {
		return fmt.Errorf("attach system disk: %w", err)
	}
	return os.Rename(f.Name(), config)
}

func run(args []string) error {
	for i, token := range args {
		if token != "create" {
			continue
		}
		bundle, err := os.Getwd()
		if err != nil {
			return err
		}
		for j := i + 1; j < len(args); j++ {
			if (args[j] == "--bundle" || args[j] == "-b") && j+1 < len(args) {
				bundle = args[j+1]
			}
			if b, ok := strings.CutPrefix(args[j], "--bundle="); ok {
				bundle = b
			}
		}
		if err = rewrite(bundle); err != nil {
			return err
		}
		break
	}
	// The shim invokes this as a transparent proxy for a build-time fixed
	// binary. Arguments are passed verbatim as argv, never through a shell.
	// #nosec G204 G702 -- Only containerd supplies argv. The guest cannot choose the executable.
	return syscall.Exec(runtimeBinary, append([]string{filepath.Base(runtimeBinary)}, args...), os.Environ())
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
