package store

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// breakPublishedTree removes the tree directory from a published replica, leaving only the marker.
// The parent is unsealed first because deleting a child requires write permission on its directory.
func breakPublishedTree(t *testing.T, s *Store, hex string) {
	t.Helper()
	published := filepath.Join(s.Root(), publishedDir, hex)
	require.NoError(t, os.Chmod(published, workingDirMode)) //nolint:gosec // test helper unsealing the replica parent
	tree := filepath.Join(published, treeDir)
	require.NoError(t, removeAllWritable(tree))
}

// TestBrokenReplicaIsNotAHitAndIsReplaced verifies that a broken replica (marker exists but tree is
// missing) is not treated as a published hit, and can be replaced by a new attempt.
func TestBrokenReplicaIsNotAHitAndIsReplaced(t *testing.T) {
	s := openTestStore(t)

	// Publish a valid tree.
	a1, err := s.NewAttempt(testHex)
	require.NoError(t, err)
	writeAttemptFile(t, a1, "config.json", "{}")
	writeAttemptFile(t, a1, "sub/model.safetensors", "weights")
	require.NoError(t, a1.Publish(Marker{Digest: "sha256:" + testHex, ManifestFormat: "gpustack-manifest v1", SizeBytes: 9, FileCount: 2}))

	// Verify it's published.
	assert.True(t, s.IsPublished(testHex), "a valid published tree is a hit")
	published, err := s.Published()
	require.NoError(t, err)
	require.Len(t, published, 1)

	// Break the replica by removing the tree directory.
	breakPublishedTree(t, s, testHex)

	// A broken replica is not a hit.
	assert.False(t, s.IsPublished(testHex), "a marker without its tree is not a hit")
	published, err = s.Published()
	require.NoError(t, err)
	assert.Empty(t, published, "a broken replica is not listed as published")

	// An unreferenced broken replica can be reclaimed.
	removed, err := s.RemoveUnreferenced(t.Context(), testHex)
	require.NoError(t, err)
	assert.True(t, removed, "an unreferenced broken replica is reclaimable")

	// Publish a replacement.
	a2, err := s.NewAttempt(testHex)
	require.NoError(t, err)
	writeAttemptFile(t, a2, "config.json", "{}")
	writeAttemptFile(t, a2, "sub/model.safetensors", "new weights")
	require.NoError(t, a2.Publish(Marker{Digest: "sha256:" + testHex, ManifestFormat: "gpustack-manifest v1", SizeBytes: 9, FileCount: 2}))

	// The replacement is now published.
	assert.True(t, s.IsPublished(testHex), "the replacement is a hit")
	published, err = s.Published()
	require.NoError(t, err)
	require.Len(t, published, 1)

	// Verify the tree content is the new one.
	tree := s.PublishedTree(testHex)
	b, err := os.ReadFile(filepath.Join(tree, "sub", "model.safetensors"))
	require.NoError(t, err)
	assert.Equal(t, []byte("new weights"), b)
}

// TestBrokenReplicaWithReferenceIsNotReclaimed verifies that a broken replica with a live reference
// is not reclaimed by the collector.
func TestBrokenReplicaWithReferenceIsNotReclaimed(t *testing.T) {
	s := openTestStore(t)

	// Publish a valid tree.
	a1, err := s.NewAttempt(testHex)
	require.NoError(t, err)
	writeAttemptFile(t, a1, "config.json", "{}")
	require.NoError(t, a1.Publish(Marker{Digest: "sha256:" + testHex}))

	// Claim it (record a reference).
	require.NoError(t, s.WriteRef(Ref{VolumeID: "vol-1", TargetPath: "/mnt/model", Hex: testHex}))

	// Break the replica.
	breakPublishedTree(t, s, testHex)

	// A broken replica is not a hit.
	assert.False(t, s.IsPublished(testHex))

	// But it's not reclaimed because it has a reference.
	removed, err := s.RemoveUnreferenced(t.Context(), testHex)
	require.NoError(t, err)
	assert.False(t, removed, "a broken replica with a reference is not reclaimed")

	// The published directory still exists (it wasn't moved to trash).
	_, err = os.Stat(filepath.Join(s.Root(), publishedDir, testHex))
	assert.NoError(t, err, "the broken replica's directory stays for rematerialization")
}

// TestPublishReplacesABrokenReplica verifies that publishing a new attempt when a broken replica
// exists at the target path succeeds by moving the broken replica to trash.
func TestPublishReplacesABrokenReplica(t *testing.T) {
	s := openTestStore(t)

	// Publish a valid tree.
	a1, err := s.NewAttempt(testHex)
	require.NoError(t, err)
	writeAttemptFile(t, a1, "config.json", "{}")
	require.NoError(t, a1.Publish(Marker{Digest: "sha256:" + testHex}))

	// Break the replica.
	breakPublishedTree(t, s, testHex)

	// Verify it's not published.
	assert.False(t, s.IsPublished(testHex))

	// Publish a new attempt to the same hex. The broken replica should be moved to trash.
	a2, err := s.NewAttempt(testHex)
	require.NoError(t, err)
	writeAttemptFile(t, a2, "config.json", "{}")
	require.NoError(t, a2.Publish(Marker{Digest: "sha256:" + testHex}))

	// The new publish succeeded.
	assert.True(t, s.IsPublished(testHex))

	// Verify only one marker exists in published/.
	published, err := s.Published()
	require.NoError(t, err)
	require.Len(t, published, 1)

	// The broken replica was moved to trash (and will be cleaned by EmptyTrash).
	trash, err := os.ReadDir(filepath.Join(s.Root(), trashDir))
	require.NoError(t, err)
	assert.Len(t, trash, 1, "the broken replica was moved to trash")
}
