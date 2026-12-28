package privateenv

import (
	"errors"
	"strings"
	"testing"

	"gpustack.ai/gpustack/pkg/utils/json"
)

func firstRequest() SaveRequest {
	return SaveRequest{
		Run: Run{
			Identity: Identity{OwnerPrincipalID: 7, InstanceID: 12, EnvironmentID: "11111111111141118111111111111111"},
			RunID:    "22222222222242228222222222222222",
		},
		RequestID: "33333333333343338333333333333333", Version: 1,
		BaseDigest: "sha256:" + strings.Repeat("a", 64), Architecture: "amd64",
	}
}

func mustDigest(t *testing.T, m Manifest) string {
	t.Helper()
	digest, err := m.Digest()
	if err != nil {
		t.Fatal(err)
	}
	return digest
}

func nextRequest(t *testing.T, parent Manifest) SaveRequest {
	t.Helper()
	r := parent.SaveRequest
	r.Version++
	r.ParentDigest = mustDigest(t, parent)
	r.RunID = "44444444444444448444444444444444"
	r.RequestID = "55555555555545558555555555555555"
	return r
}

func TestManifestDigest(t *testing.T) {
	m := Manifest{firstRequest(), checksum(nil)}
	// Cross-language checksum for the compact, ordered save fields.
	if got := mustDigest(t, m); got != "sha256:2448cec282e479129b39fe63e13324f46fda945d3faf1fc15fa0ed5411d67d65" {
		t.Fatalf("unexpected manifest digest %s", got)
	}
	m.ContentDigest = ""
	if !errors.Is(m.Validate(m.Run, nil), ErrIntegrity) {
		t.Fatal("missing changes accepted")
	}
}

func TestRequiredFields(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*Manifest)
	}{
		{"owner", func(m *Manifest) { m.OwnerPrincipalID = 0 }},
		{"instance", func(m *Manifest) { m.InstanceID = -1 }},
		{"environment", func(m *Manifest) { m.EnvironmentID = "" }},
		{"run", func(m *Manifest) { m.RunID = strings.Repeat("a", 32) }},
		{"request", func(m *Manifest) { m.RequestID = "" }},
		{"version", func(m *Manifest) { m.Version = 0 }},
		{"tag", func(m *Manifest) { m.BaseDigest = "example:stable" }},
		{"architecture", func(m *Manifest) { m.Architecture = "" }},
		{"unexpected parent", func(m *Manifest) { m.ParentDigest = m.BaseDigest }},
		{"missing parent", func(m *Manifest) { m.Version++ }},
		{"checksum", func(m *Manifest) { m.ContentDigest = "sha256:0" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := Manifest{firstRequest(), checksum(nil)}
			tc.edit(&m)
			if _, err := m.Digest(); !errors.Is(err, ErrIntegrity) {
				t.Fatalf("invalid manifest: %v", err)
			}
		})
	}
}

func TestLineage(t *testing.T) {
	parent := Manifest{firstRequest(), checksum(nil)}
	if err := parent.Validate(parent.Run, nil); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		edit func(*SaveRequest)
		want error
	}{
		{"new boot", func(*SaveRequest) {}, nil},
		{"wrong owner", func(r *SaveRequest) { r.OwnerPrincipalID++ }, ErrIncompatible},
		{"sibling instance", func(r *SaveRequest) { r.InstanceID++ }, ErrIncompatible},
		{"different environment", func(r *SaveRequest) { r.EnvironmentID = r.RunID }, ErrIncompatible},
		{"tag retargeted", func(r *SaveRequest) { r.BaseDigest = checksum([]byte("new base")) }, ErrIncompatible},
		{"other platform", func(r *SaveRequest) { r.Architecture = "arm64" }, ErrIncompatible},
		{"skipped parent", func(r *SaveRequest) { r.Version++ }, ErrConflict},
		{"request reuse", func(r *SaveRequest) { r.RequestID = parent.RequestID }, ErrConflict},
		{"wrong digest", func(r *SaveRequest) { r.ParentDigest = r.BaseDigest }, ErrIntegrity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := nextRequest(t, parent)
			tc.edit(&r)
			if err := r.Validate(r.Run, &parent); !errors.Is(err, tc.want) {
				t.Fatalf("lineage: %v, want %v", err, tc.want)
			}
		})
	}
	r := nextRequest(t, parent)
	if !errors.Is(r.Validate(parent.Run, &parent), ErrIncompatible) || !errors.Is(r.Validate(r.Run, nil), ErrConflict) {
		t.Fatal("accepted stale run or absent parent")
	}
}

func TestResult(t *testing.T) {
	m := Manifest{firstRequest(), checksum(nil)}
	digest := mustDigest(t, m)
	for _, tc := range []struct {
		name   string
		result SaveResult
		want   error
	}{
		{"ready", SaveResult{m, "ready", digest, ""}, nil},
		{"failed", SaveResult{Manifest{m.SaveRequest, ""}, "failed", "", ErrBusy}, nil},
		{"wrong digest", SaveResult{m, "ready", m.ContentDigest, ""}, ErrIntegrity},
		{"mixed", SaveResult{m, "ready", digest, ErrBusy}, ErrIntegrity},
		{"failure with content", SaveResult{m, "failed", "", ErrBusy}, ErrIntegrity},
		{"unsafe error", SaveResult{Manifest{m.SaveRequest, ""}, "failed", "", "unsanitized"}, ErrIntegrity},
		{"unconfirmed", SaveResult{m, "pending", digest, ""}, ErrIntegrity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := json.Marshal(tc.result)
			if err != nil {
				t.Fatal(err)
			}
			var result SaveResult
			if err := json.Unmarshal(data, &result); err != nil || result != tc.result {
				t.Fatalf("round trip: %+v, %v", result, err)
			}
			if err := result.Validate(m.SaveRequest); !errors.Is(err, tc.want) {
				t.Fatalf("result: %v, want %v", err, tc.want)
			}
			if !errors.Is(result.Validate(nextRequest(t, m)), ErrConflict) {
				t.Fatal("accepted late result")
			}
		})
	}
}
