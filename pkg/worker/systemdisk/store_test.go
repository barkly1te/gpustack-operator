package systemdisk

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func sample(t *testing.T) (Store, Version, []byte) {
	t.Helper()
	root := t.TempDir()
	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatal(err)
	}
	payload := []byte("opaque OCI contents")
	return Store{Root: root}, Version{
		Target: Target{Cluster: 3, Owner: 7, Environment: "aaaaaaaaaaaa4aaabaaaaaaaaaaaaaaa", Platform: "linux/amd64", Base: sum([]byte("base")), BaseBytes: 30_000_000_000},
		Run:    "bbbbbbbbbbbb4bbb8bbbbbbbbbbbbbbb", Digest: sum(payload), Size: int64(len(payload)), ExpandedBytes: 10_000_000_000,
	}, payload
}

func TestSaveAndReopen(t *testing.T) {
	s, v, b := sample(t)
	ref, err := s.Save(v, bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	for _, withParent := range []string{"", ref} {
		v.Parent = withParent
		if again, e := s.Save(v, nil); e != nil || again != ref {
			t.Fatalf("unchanged retry: %s %v", again, e)
		}
	}
	v.Parent = ref
	v.Digest = sum([]byte("new"))
	v.Size = 3
	if _, err = s.Save(v, bytes.NewReader([]byte("x"))); err == nil {
		t.Fatal("published partial write")
	}
	v.ExpandedBytes = 0
	if _, err = s.Save(v, bytes.NewReader([]byte("new"))); err == nil {
		t.Fatal("published invalid size")
	}
	v.ExpandedBytes = 80_000_000_000
	newer, err := s.Save(v, bytes.NewReader([]byte("new")))
	if err != nil || newer == ref {
		t.Fatalf("retry: %s %v", newer, err)
	}
	f, _, err := s.Open(v.Target, ref)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(f)
	if err = errors.Join(err, f.Close()); err != nil || !bytes.Equal(got, b) {
		t.Fatalf("rollback version: %q %v", got, err)
	}
	v.Digest = sum([]byte("old"))
	if _, err = s.Save(v, bytes.NewReader([]byte("old"))); err == nil {
		t.Fatal("published stale save")
	}
}

func TestRejectMismatches(t *testing.T) {
	s, v, b := sample(t)
	ref, err := s.Save(v, bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	for _, modify := range []func(*Target){
		func(x *Target) { x.Owner++ }, func(x *Target) { x.Cluster++ },
		func(x *Target) { x.Environment = x.Environment[:31] + "1" },
		func(x *Target) { x.Environment = "../outside" }, func(x *Target) { x.Base = sum([]byte("other")) },
		func(x *Target) { x.Platform = "linux/arm64" }, func(x *Target) { x.BaseBytes++ },
	} {
		target := v.Target
		modify(&target)
		if _, _, e := s.Open(target, ref); e == nil {
			t.Fatal("exposed mismatched version")
		}
	}
	dir, _ := s.dir(v.Target)
	if err = os.WriteFile(filepath.Join(dir, "blob-"+v.Digest), []byte("corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err = s.Open(v.Target, ref); err == nil {
		t.Fatal("corrupt version returned")
	}
	if _, err = s.Save(v, nil); err == nil {
		t.Fatal("corrupt version acknowledged")
	}
}
