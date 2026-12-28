package systemdisk

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"

	"golang.org/x/sys/unix"
)

// Mount is a private transport from kubelet to the OCI runtime. Never expose
// this mount or its control files to a workload.
const (
	// Versioned mount paths make an older node handler reject the descriptor
	// instead of leaving the cancellation control visible in the guest.
	Transport  = "/.gpustack-system-disk"
	Mount      = Transport + "/private"
	Control    = Transport + "/control"
	Descriptor = "GPUSTACK_DISK_DESCRIPTOR"
)

// Disk binds an exclusive filesystem to a particular workload and initial
// launch. Run is deliberately outside this immutable record.
type Disk struct {
	Owner       string
	Environment string
	Origin      string
	Base        string
	ClaimUID    string
}

var personal = regexp.MustCompile("^gpustack-user-[1-9][0-9]*$")

type Launch struct {
	Disk
	Run string
	// Unused authorizes the pinned, never-initialized claim to retry initialization.
	Unused bool `json:"unused,omitempty"`
}

func (l Launch) Validate() error {
	if !personal.MatchString(l.Owner) || !identity.MatchString(l.Environment) ||
		!identity.MatchString(l.Origin) || !identity.MatchString(l.Run) || !digest.MatchString(l.Base) || l.ClaimUID == "" {
		return errMismatch
	}
	return nil
}

// CheckFilesystem requires an entire dedicated filesystem. A request, a
// namespace subdirectory or a quota shown by an NFS gateway is insufficient.
func CheckFilesystem(dir string, fixture bool) error {
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err != nil {
		return err
	}
	if fs.Type != unix.EXT4_SUPER_MAGIC && fs.Type != unix.XFS_SUPER_MAGIC && (!fixture || fs.Type != unix.TMPFS_MAGIC) {
		return errors.New("expected an exclusive ext4 or XFS volume")
	}
	var here, parent unix.Stat_t
	if err := unix.Lstat(dir, &here); err != nil {
		return err
	}
	if err := unix.Stat(filepath.Dir(dir), &parent); err != nil {
		return err
	}
	if here.Dev == parent.Dev || here.Mode&unix.S_IFMT != unix.S_IFDIR || here.Uid != 0 || here.Mode&0o022 != 0 {
		return errors.New("expected a dedicated administrator-owned mount")
	}
	return nil
}

// Prepare runs before runc installs any mounts or secrets. ReadWriteOncePod
// must fence other nodes. Only a first use may populate an empty disk.
// Check the per-Pod fence while holding the same lock as CancelUnused.
func Prepare(dir, control string, l Launch) (string, error) {
	if control == "" {
		return "", errors.New("missing launch control")
	}
	return prepare(dir, l, true, control)
}

// Flush verifies the existing layout and waits for pending filesystem writes.
// A stop cannot create an absent layout or use an empty replacement volume.
func Flush(dir string, l Launch) error {
	if _, err := prepare(dir, l, false, ""); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	if err = unix.Syncfs(int(d.Fd())); err != nil {
		return err
	}
	var fs unix.Statfs_t
	if err = unix.Fstatfs(int(d.Fd()), &fs); err != nil {
		return err
	}
	if fs.Bavail == 0 || (fs.Files > 0 && fs.Ffree == 0) {
		return unix.ENOSPC
	}
	return nil
}

// CancelUnused fences a Pod that has not yet initialized the original claim.
// The disk is mounted read-only here. Only the Pod's separate EmptyDir changes.
// A retry observes the marker even if the helper or controller restarted.
func CancelUnused(dir, control string, l Launch) error {
	if control == "" || (l.Run != l.Origin && !l.Unused) {
		return errors.New("no first-use grant")
	}
	d, err := lockDisk(dir, l)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	if err = requireEmptyDisk(d); err != nil {
		return err
	}
	c, err := os.Open(control)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	if err = unix.Mkdirat(int(c.Fd()), "cancelled", 0o700); err != nil && !errors.Is(err, unix.EEXIST) {
		return err
	}
	return c.Sync()
}

func lockDisk(dir string, l Launch) (*os.File, error) {
	if err := l.Validate(); err != nil {
		return nil, err
	}
	d, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	if err = unix.Flock(int(d.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = d.Close()
		return nil, err
	}
	return d, nil
}

func prepare(dir string, l Launch, initialize bool, control string) (string, error) {
	d, err := lockDisk(dir, l)
	if err != nil {
		return "", err
	}
	defer func() { _ = d.Close() }()
	if control != "" {
		c, openErr := os.Open(control)
		if openErr != nil {
			return "", openErr
		}
		defer func() { _ = c.Close() }()
		var st unix.Stat_t
		if !errors.Is(unix.Fstatat(int(c.Fd()), "cancelled", &st, unix.AT_SYMLINK_NOFOLLOW), unix.ENOENT) {
			return "", errors.New("private disk launch cancelled or control unavailable")
		}
	}
	state := filepath.Join(dir, "system-v1")
	meta := filepath.Join(state, "identity.json")
	root := filepath.Join(state, "upper")
	if st, e := os.Lstat(state); e == nil {
		if !st.IsDir() || st.Mode().Perm() != 0o700 {
			return "", errMismatch
		}
		var stMeta, stParent unix.Stat_t
		if unix.Lstat(state, &stParent) != nil || stParent.Uid != 0 || unix.Lstat(meta, &stMeta) != nil || stMeta.Uid != 0 ||
			stMeta.Mode != unix.S_IFREG|0o600 || stMeta.Size > 4096 {
			return "", errMismatch
		}
		data, readErr := os.ReadFile(meta)
		var saved Disk
		if readErr != nil || json.Unmarshal(data, &saved) != nil || saved != l.Disk {
			return "", errMismatch
		}
		if info, statErr := os.Lstat(root); statErr != nil || !info.IsDir() {
			return "", errMismatch
		}
		if info, statErr := os.Lstat(filepath.Join(state, "work")); statErr != nil || !info.IsDir() {
			return "", errMismatch
		}
		return root, nil
	} else if !errors.Is(e, os.ErrNotExist) {
		return "", e
	}
	if !initialize || (l.Run != l.Origin && !l.Unused) {
		return "", errors.New("missing original system disk on restart")
	}
	if err = requireEmptyDisk(d); err != nil {
		return "", err
	}
	tmp, err := os.MkdirTemp(dir, ".prepare-")
	if err != nil {
		return "", err
	}
	defer func() { _ = os.RemoveAll(tmp) }()
	for _, name := range []string{"upper", "work"} {
		if err = os.Mkdir(filepath.Join(tmp, name), 0o755); err != nil {
			return "", err
		}
	}
	data, err := json.Marshal(l.Disk)
	if err != nil {
		return "", err
	}
	if err = os.WriteFile(filepath.Join(tmp, "identity.json"), data, 0o600); err != nil {
		return "", err
	}
	if err = unix.Syncfs(int(d.Fd())); err != nil {
		return "", err
	}
	if err = os.Rename(tmp, state); err != nil {
		return "", err
	}
	return root, d.Sync()
}

func requireEmptyDisk(d *os.File) error {
	entries, err := d.ReadDir(-1)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Name() != "lost+found" || !entry.IsDir() {
			return errors.New("refusing to initialize nonempty disk")
		}
	}
	return nil
}
