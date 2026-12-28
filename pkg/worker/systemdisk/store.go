// Package systemdisk stores immutable deltas for a trusted node runtime.
// The caller supplies the measured base, environment identity and exclusive
// launch from the control plane. Never mount this root into a workload.
package systemdisk

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"syscall"
)

var (
	identity    = regexp.MustCompile("^[0-9a-f]{12}4[0-9a-f]{3}[89ab][0-9a-f]{15}$")
	digest      = regexp.MustCompile("^sha256:[a-f0-9]{64}$")
	errMismatch = errors.New("system disk identity or content mismatch")
)

// Target identifies the owner and the exact compatible runtime of a disk.
type Target struct {
	Cluster     int64
	Owner       int64
	Environment string
	Base        string
	Platform    string
	BaseBytes   int64
}

// Version describes a complete delta relative to Base, never to a mutable tag.
// ExpandedBytes is a conservative upper bound before deduplication.
type Version struct {
	Target
	Run           string
	Digest        string
	Size          int64
	ExpandedBytes int64
	Parent        string
}

// Store needs an administrator-owned filesystem with POSIX locking, hard links,
// directory fsync and atomic rename. No workload may write to this directory.
type Store struct {
	Root string
}

func (s Store) dir(t Target) (string, error) {
	if t.Cluster <= 0 || t.Owner <= 0 || !identity.MatchString(t.Environment) ||
		!digest.MatchString(t.Base) || t.Platform != "linux/amd64" ||
		t.BaseBytes <= 0 || !filepath.IsAbs(s.Root) {
		return "", errMismatch
	}
	info, err := os.Lstat(s.Root)
	if err != nil {
		return "", err
	}
	if !info.IsDir() || info.Mode().Perm()&0o077 != 0 {
		return "", errors.New("expected private system disk root")
	}
	return filepath.Join(s.Root, fmt.Sprintf("%d-%d-%s", t.Cluster, t.Owner, t.Environment)), nil
}

func (s Store) valid(v Version) bool {
	return identity.MatchString(v.Run) && digest.MatchString(v.Digest) &&
		(v.Parent == "" || digest.MatchString(v.Parent)) && v.Size > 0 && v.Size < math.MaxInt64 &&
		v.ExpandedBytes > 0
}

func sum(b []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(b)) }

func copyChecked(w io.Writer, r io.Reader, v Version) error {
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(w, h), io.LimitReader(r, v.Size+1))
	if err != nil {
		return err
	}
	if n != v.Size || "sha256:"+hex.EncodeToString(h.Sum(nil)) != v.Digest {
		return errMismatch
	}
	return nil
}

// temporary writes a durable file in the same directory as its destination.
func temporary(dir string, write func(io.Writer) error) (name string, err error) {
	f, err := os.CreateTemp(dir, ".staged-")
	if err != nil {
		return "", err
	}
	name = f.Name()
	defer func() {
		err = errors.Join(err, f.Close())
		if err != nil {
			_ = os.Remove(name)
		}
	}()
	if err = write(f); err == nil {
		err = f.Sync()
	}
	return name, err
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

func manifest(dir, ref string) (Version, error) {
	var v Version
	if !digest.MatchString(ref) {
		return v, errMismatch
	}
	raw, err := os.ReadFile(filepath.Join(dir, "manifest-"+ref))
	if err != nil {
		return v, err
	}
	if sum(raw) != ref {
		return v, errMismatch
	}
	err = json.Unmarshal(raw, &v)
	return v, err
}

func checkedBlob(dir string, v Version) (*os.File, error) {
	file, err := os.Open(filepath.Join(dir, "blob-"+v.Digest))
	if err != nil {
		return nil, err
	}
	if err = copyChecked(io.Discard, file, v); err == nil {
		_, err = file.Seek(0, io.SeekStart)
	}
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return file, nil
}

// Open verifies the requested immutable version before returning any bytes.
// A missing or corrupt version is never silently replaced with a previous one.
func (s Store) Open(t Target, ref string) (*os.File, Version, error) {
	dir, err := s.dir(t)
	if err != nil {
		return nil, Version{}, err
	}
	v, err := manifest(dir, ref)
	if err != nil {
		return nil, Version{}, err
	}
	if !s.valid(v) || v.Target != t {
		return nil, Version{}, errMismatch
	}
	f, err := checkedBlob(dir, v)
	return f, v, err
}

func stageBlob(dir string, v Version, src io.Reader) error {
	_, err := os.Stat(filepath.Join(dir, "blob-"+v.Digest))
	if err == nil {
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	name, err := temporary(dir, func(w io.Writer) error { return copyChecked(w, src, v) })
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(name) }()
	return os.Link(name, filepath.Join(dir, "blob-"+v.Digest))
}

// Save checks an expected parent under an exclusive lock and publishes CURRENT
// last. A repeated save with identical content consumes no input. A stale launch
// cannot replace a newer parent. The caller must fence writes before capture.
func (s Store) Save(v Version, src io.Reader) (string, error) {
	dir, err := s.dir(v.Target)
	if err != nil {
		return "", err
	}
	if !s.valid(v) {
		return "", errMismatch
	}
	if err = os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return "", err
	}
	if err = syncDir(s.Root); err != nil {
		return "", err
	}
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return "", err
	}
	defer func() { _ = lock.Close() }()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return "", err
	}
	head := filepath.Join(dir, "CURRENT")
	current, err := os.ReadFile(head)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if err == nil {
		f, prior, openErr := s.Open(v.Target, string(current))
		if openErr != nil {
			return "", openErr
		}
		if err = f.Close(); err != nil {
			return "", err
		}
		if prior == v || (string(current) == v.Parent && prior.Digest == v.Digest && prior.Size == v.Size && prior.ExpandedBytes == v.ExpandedBytes) {
			return string(current), syncDir(dir)
		}
	}
	if string(current) != v.Parent {
		return "", errors.New("stale system disk parent")
	}
	if err = stageBlob(dir, v, src); err != nil {
		return "", err
	}
	f, err := checkedBlob(dir, v)
	if err != nil {
		return "", err
	}
	if err = f.Close(); err != nil {
		return "", err
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	ref := sum(raw)
	if err = publish(dir, filepath.Join(dir, "manifest-"+ref), raw); err != nil {
		return "", err
	}
	if err = publish(dir, head, []byte(ref)); err != nil {
		return "", err
	}
	return ref, nil
}

func publish(dir, path string, raw []byte) error {
	staged, err := temporary(dir, func(w io.Writer) error {
		_, e := w.Write(raw)
		return e
	})
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(staged) }()
	if err = os.Rename(staged, path); err != nil {
		return err
	}
	return syncDir(dir)
}
