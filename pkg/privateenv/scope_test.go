package privateenv

import "testing"

func testScope(t *testing.T) Scope {
	t.Helper()
	s, err := NewScope("/personal", []string{"/opt/data", "/etc/mounted.conf"}, []string{"/etc/key"})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestScope(t *testing.T) {
	s := testScope(t)
	for _, tc := range []struct {
		paths            []string
		include, invalid bool
	}{
		{[]string{"/etc/config", "/usr/bin/tool", "/var/lib/dpkg/status", "/opt/database"}, true, false},
		{[]string{"/personal/note", "/workspace", "/dev/gpu", "/proc/self", "/sys/fs", "/run/secrets/key"}, false, false},
		{[]string{"/opt/data/x", "/etc/mounted.conf", "/etc/key", "/var/run/sshd-authorized-keys/key"}, false, false},
		{[]string{"/", "", "relative", "/etc/../dev", "/a//b", "/a\x00b", "/x/", "/\xff"}, false, true},
	} {
		for _, name := range tc.paths {
			got, err := s.Includes(name)
			if got != tc.include || (err != nil) != tc.invalid {
				t.Errorf("Includes(%q) = %v, %v", name, got, err)
			}
		}
	}
	for _, mounts := range [][]string{nil, {"/../data"}, {"/"}} {
		if _, err := NewScope("/personal", mounts, []string{}); err == nil {
			t.Errorf("accepted unsafe mounts %v", mounts)
		}
	}
}
