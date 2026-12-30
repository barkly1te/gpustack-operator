package materialize

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"gpustack.ai/gpustack/pkg/modelmanager/store"
)

// removeAllWritable removes a tree whose directories were sealed read-only. The plugin runs as root,
// which may remove them anyway; making every directory writable first keeps the removal correct for
// a caller that is not, the tests among them.
func removeAllWritable(path string) error {
	_ = filepath.WalkDir(path, func(p string, e fs.DirEntry, err error) error {
		if err == nil && e.IsDir() {
			_ = os.Chmod(p, 0o755) //nolint:gosec // test helper unsealing directories for removal
		}
		return nil
	})

	return os.RemoveAll(path)
}

// breakPublishedReplica removes the tree directory while leaving its marker in place. The parent is
// also unsealed because deleting a child requires write permission on that directory.
func breakPublishedReplica(t *testing.T, s *store.Store, hex string) {
	t.Helper()
	published := filepath.Join(s.Root(), "published", hex)
	require.NoError(t, os.Chmod(published, 0o755)) //nolint:gosec // test helper unsealing the replica parent
	tree := s.PublishedTree(hex)
	require.NoError(t, removeAllWritable(tree))
}

// TestEnsureRematerializesABrokenReplica verifies that when a published tree's directory is broken
// (marker exists but tree missing), Ensure does not return Published, and the next attempt
// rematerializes the content from the hub.
func TestEnsureRematerializesABrokenReplica(t *testing.T) {
	env := newTestEnv(t, repoFiles())
	req := env.request("owner/repo", "uid-a", "token-a")

	// Materialize and publish.
	env.m.Ensure(context.Background(), req)
	env.waitIdle(t, req.Hex)
	require.True(t, env.store.IsPublished(req.Hex))

	// Break the published replica by removing its tree directory.
	breakPublishedReplica(t, env.store, req.Hex)

	// Ensure does not return Published for a broken replica.
	p := env.m.Ensure(context.Background(), req)
	assert.False(t, p.Published, "a broken replica is not reported as published")

	// Wait for the rematerialization to complete.
	env.waitIdle(t, req.Hex)

	// The tree is republished.
	require.True(t, env.store.IsPublished(req.Hex), "the broken replica was rematerialized")

	// Verify the hub was contacted again (model body transferred).
	recorded := env.hub.recorded()
	assert.NotEmpty(t, recorded, "the hub was contacted for rematerialization")

	// Verify the content is correct.
	b, err := os.ReadFile(filepath.Join(env.store.PublishedTree(req.Hex), "sub", "model.safetensors"))
	require.NoError(t, err)
	assert.Equal(t, []byte("www"), b[:3], "the rematerialized content is from the hub")
}

// TestEnsureDoesNotServeABrokenReplicaAsHit verifies that Ensure starts a new attempt when it finds
// a broken replica, rather than returning Published immediately.
func TestEnsureDoesNotServeABrokenReplicaAsHit(t *testing.T) {
	env := newTestEnv(t, repoFiles())
	req := env.request("owner/repo", "uid-a", "token-a")

	// Materialize and publish.
	env.m.Ensure(context.Background(), req)
	env.waitIdle(t, req.Hex)
	require.True(t, env.store.IsPublished(req.Hex))

	// Record the hub request count before breaking.
	before := len(env.hub.recorded())

	// Break the published replica by removing its tree directory.
	breakPublishedReplica(t, env.store, req.Hex)

	// Ensure starts a new attempt (not Published).
	p := env.m.Ensure(context.Background(), req)
	assert.False(t, p.Published)
	assert.Equal(t, codes.Aborted, p.Code, "Ensure reports the attempt is running")

	env.waitIdle(t, req.Hex)

	// The hub was contacted again.
	after := len(env.hub.recorded())
	assert.Greater(t, after, before, "the hub was contacted for rematerialization")
}
