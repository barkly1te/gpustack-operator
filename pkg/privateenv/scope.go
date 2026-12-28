package privateenv

import (
	"path"
	"strings"
	"unicode/utf8"
)

// Scope excludes volumes, platform injections, devices and transient mounts
// from main-container root changes. Its zero value denies access.
type Scope struct {
	excluded []string
}

func canonical(name string) bool {
	return path.IsAbs(name) && name != "/" && path.Clean(name) == name && utf8.ValidString(name) && !strings.ContainsRune(name, 0)
}

// NewScope requires complete runtime inventories, including file mounts and
// injected keys outside standard locations. Empty lists must be explicit.
func NewScope(workVolume string, mounts, injected []string) (Scope, error) {
	if mounts == nil || injected == nil {
		return Scope{}, ErrIncompatible
	}
	fixed := []string{
		workVolume, "/workspace", "/dev", "/proc", "/sys", "/run", "/var/run",
		"/etc/hosts", "/etc/hostname", "/etc/resolv.conf", "/root/.ssh", "/var/lib/kubelet",
	}
	roots := make([]string, 0, len(fixed)+len(mounts)+len(injected))
	roots = append(roots, fixed...)
	roots = append(roots, mounts...)
	roots = append(roots, injected...)
	for _, root := range roots {
		if !canonical(root) {
			return Scope{}, ErrIncompatible
		}
	}
	return Scope{excluded: roots}, nil
}

func contains(root, name string) bool {
	return name == root || strings.HasPrefix(name, root+"/")
}

// Includes checks canonical container paths, not host paths. Callers must
// never follow links or replace an ancestor of an excluded path.
func (s Scope) Includes(name string) (bool, error) {
	if len(s.excluded) == 0 || !canonical(name) {
		return false, ErrIncompatible
	}
	for _, root := range s.excluded {
		if contains(root, name) {
			return false, nil
		}
	}
	return true, nil
}
