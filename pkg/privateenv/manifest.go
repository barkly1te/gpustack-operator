// Package privateenv defines storage-independent private instance versions.
// Identity and immutable image facts must come from the trusted control plane.
package privateenv

import (
	"regexp"

	"gpustack.ai/gpustack/pkg/utils/json"
	"gpustack.ai/gpustack/pkg/utils/stringx"
)

// SaveError is a public-safe error code, never a path or backend message.
type SaveError string

// Save failures do not authorize a stop or a change of recoverable version.
const (
	ErrBusy         SaveError = "busy"
	ErrCanceled     SaveError = "canceled"
	ErrIncompatible SaveError = "incompatible"
	ErrUnavailable  SaveError = "unavailable"
	ErrIntegrity    SaveError = "integrity"
	ErrConflict     SaveError = "conflict"
)

// Error returns the wire code.
func (e SaveError) Error() string { return string(e) }

var (
	uuidPattern   = regexp.MustCompile(`^[0-9a-f]{12}4[0-9a-f]{3}[89ab][0-9a-f]{15}$`)
	digestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// Identity isolates instances even when the owner and base are identical.
type Identity struct {
	OwnerPrincipalID int64  `json:"owner_principal_id"`
	InstanceID       int64  `json:"instance_id"`
	EnvironmentID    string `json:"environment_id"`
}

// Run identifies one server-issued boot, not a Pod or a shell environment.
type Run struct {
	Identity
	RunID string `json:"run_id"`
}

func (r Run) valid() bool {
	return r.OwnerPrincipalID > 0 && r.InstanceID > 0 && uuidPattern.MatchString(r.EnvironmentID) && uuidPattern.MatchString(r.RunID)
}

// SaveRequest pins the original resolved base, not its mutable image tag.
// Retries keep RequestID. ParentDigest is absent only for version one.
type SaveRequest struct {
	Run
	RequestID    string `json:"request_id"`
	Version      int64  `json:"version"`
	BaseDigest   string `json:"base_digest"`
	Architecture string `json:"architecture"`
	ParentDigest string `json:"parent_digest,omitempty"`
}

func (r SaveRequest) valid() bool {
	switch r.Architecture {
	case "amd64", "arm64", "loong64", "ppc64le", "riscv64", "s390x":
	default:
		return false
	}
	return r.Run.valid() && uuidPattern.MatchString(r.RequestID) && digestPattern.MatchString(r.BaseDigest) &&
		((r.Version == 1 && r.ParentDigest == "") || (r.Version > 1 && digestPattern.MatchString(r.ParentDigest)))
}

// Validate checks the active run and the trusted last committed manifest.
// A previous boot is allowed as a parent, a different environment is not.
func (r SaveRequest) Validate(active Run, parent *Manifest) error {
	if !r.valid() || r.Run != active {
		return ErrIncompatible
	}
	if parent == nil {
		if r.Version != 1 {
			return ErrConflict
		}
		return nil
	}
	if r.Identity != parent.Identity || r.BaseDigest != parent.BaseDigest || r.Architecture != parent.Architecture {
		return ErrIncompatible
	}
	if r.Version-1 != parent.Version || r.RequestID == parent.RequestID {
		return ErrConflict
	}
	digest, err := parent.Digest()
	if err != nil || r.ParentDigest != digest {
		return ErrIntegrity
	}
	return nil
}

// Manifest commits the exact request and checksum of its private changes.
// It contains no storage locator, file names, credentials or runtime settings.
type Manifest struct {
	SaveRequest
	ContentDigest string `json:"content_digest,omitempty"`
}

// Validate checks both the lineage and the required change checksum format.
// The consumer must also verify the bytes against ContentDigest.
func (m Manifest) Validate(active Run, parent *Manifest) error {
	if err := m.SaveRequest.Validate(active, parent); err != nil {
		return err
	}
	if !digestPattern.MatchString(m.ContentDigest) {
		return ErrIntegrity
	}
	return nil
}

func checksum(data []byte) string { return "sha256:" + stringx.SumBytesBySHA256(data) }

// Digest identifies a structurally valid manifest by compact JSON in field order.
// This does not authenticate the sender or validate the parent chain.
func (m Manifest) Digest() (string, error) {
	if !m.valid() || !digestPattern.MatchString(m.ContentDigest) {
		return "", ErrIntegrity
	}
	data, err := json.Marshal(m)
	if err != nil {
		return "", err
	}
	return checksum(data), nil
}

// SaveResult echoes a pending request. Only ready carries verified digests.
type SaveResult struct {
	Manifest
	Status         string    `json:"status"`
	ManifestDigest string    `json:"manifest_digest,omitempty"`
	ErrorCode      SaveError `json:"error_code,omitempty"`
}

// Validate checks correlation and consistency, not success. Accept a ready
// result only from an authenticated publisher while expected is still pending.
func (r SaveResult) Validate(expected SaveRequest) error {
	if !expected.valid() || r.SaveRequest != expected {
		return ErrConflict
	}
	switch r.Status {
	case "ready":
		digest, err := r.Digest()
		if err == nil && r.ManifestDigest == digest && r.ErrorCode == "" {
			return nil
		}
	case "failed":
		if r.ContentDigest == "" && r.ManifestDigest == "" {
			switch r.ErrorCode {
			case ErrBusy, ErrCanceled, ErrIncompatible, ErrUnavailable, ErrIntegrity, ErrConflict:
				return nil
			}
		}
	}
	return ErrIntegrity
}
