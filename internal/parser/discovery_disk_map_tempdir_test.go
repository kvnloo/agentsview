package parser

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/tempdir"
)

// A long-running daemon outlives the temp directory it probed at startup:
// sandbox and launcher temp roots are deleted while the process keeps
// running. Discovery must recover on the next pass instead of failing
// forever with "open <tmp>/agentsview-discovery-map-*.db: no such file".
func TestNewDiscoveryDiskMapRecoversFromDeletedTempDir(t *testing.T) {
	root := t.TempDir()
	inherited := filepath.Join(root, "tmp")
	require.NoError(t, os.Mkdir(inherited, 0o700))
	for _, key := range []string{"TMPDIR", "TMP", "TEMP", "SystemTemp"} {
		t.Setenv(key, inherited)
	}
	dataDir := filepath.Join(root, "data")
	// Startup probe, as the daemon runs it, while the temp dir still exists.
	tempdir.Ensure(io.Discard, func() (string, error) { return dataDir, nil })
	t.Cleanup(func() { tempdir.Ensure(io.Discard, nil) })
	require.NoError(t, os.RemoveAll(inherited))

	index, err := newDiscoveryDiskMap(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, index.close()) })

	require.NoError(t, index.put(context.Background(), "k", "v", true))
	got, ok, err := index.get(context.Background(), "k")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, "v", got)
}
