package main

import (
	"encoding/json"
	"testing"

	"gpustack.ai/gpustack/pkg/worker/systemdisk"
)

func TestSystemDiskSplitMounts(t *testing.T) {
	mount := func(destination, source, mode string) json.RawMessage {
		data, err := json.Marshal(map[string]any{
			"destination": destination, "source": source, "type": "bind", "options": []string{mode},
		})
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	disk := mount(systemdisk.Mount, "/private", "rw")
	control := mount(systemdisk.Control, "/marker", "ro")
	work := mount("/workspace", "/shared", "rw")
	got, err := splitMounts([]json.RawMessage{control, work, disk})
	if err != nil || got.disk != "/private" || got.control != "/marker" || len(got.kept) != 1 || string(got.kept[0]) != string(work) {
		t.Fatalf("unexpected private mounts: %+v, %v", got, err)
	}
	for _, invalid := range [][]json.RawMessage{
		{mount(systemdisk.Transport, "/private", "rw")},
		{control, control, disk},
		{disk, mount(systemdisk.Control, "/marker", "rw")},
		{control, mount(systemdisk.Mount, "/private", "ro")},
	} {
		if _, err = splitMounts(invalid); err == nil {
			t.Fatal("accepted incompatible private mounts")
		}
	}
}
