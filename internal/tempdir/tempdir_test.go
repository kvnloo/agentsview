package tempdir

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// setEnv points every temp-dir variable os.TempDir reads on any
// platform at dir, restoring them when the test ends.
func setEnv(t *testing.T, dir string) {
	t.Helper()
	for _, key := range []string{"TMPDIR", "TMP", "TEMP", "SystemTemp"} {
		t.Setenv(key, dir)
	}
}

// resolver returns a data-dir resolver and clears the remembered one when the
// test ends.
func resolver(t *testing.T, dataDir string) func() (string, error) {
	t.Helper()
	t.Cleanup(func() {
		mu.Lock()
		resolveDataDir = nil
		mu.Unlock()
	})
	return func() (string, error) { return dataDir, nil }
}

func TestEnsure(t *testing.T) {
	tests := []struct {
		name       string
		tempDir    func(root string) string
		dataDir    func(t *testing.T, root string) string
		wantTemp   func(root, inherited, dataDir string) string
		wantOutput []string
	}{
		{
			name:    "writable temp dir is kept",
			tempDir: func(root string) string { return root },
			dataDir: func(_ *testing.T, root string) string {
				return filepath.Join(root, "data")
			},
			wantTemp: func(_, inherited, _ string) string { return inherited },
		},
		{
			name: "missing temp dir falls back to data dir",
			tempDir: func(root string) string {
				return filepath.Join(root, "missing")
			},
			dataDir: func(_ *testing.T, root string) string {
				return filepath.Join(root, "data")
			},
			wantTemp: func(_, _, dataDir string) string {
				return filepath.Join(dataDir, "tmp")
			},
			wantOutput: []string{"missing", "not writable", filepath.Join("data", "tmp")},
		},
		{
			name: "unusable fallback keeps inherited temp dir",
			tempDir: func(root string) string {
				return filepath.Join(root, "missing")
			},
			dataDir: func(t *testing.T, root string) string {
				t.Helper()
				// A regular file where the data directory should be makes
				// creating <data>/tmp fail.
				path := filepath.Join(root, "data")
				require.NoError(t, os.WriteFile(path, nil, 0o600))
				return path
			},
			wantTemp: func(_, inherited, _ string) string { return inherited },
			wantOutput: []string{
				"missing", "fallback", filepath.Join("data", "tmp"),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			inherited := tt.tempDir(root)
			dataDir := tt.dataDir(t, root)
			resolve := resolver(t, dataDir)
			setEnv(t, inherited)

			var stderr bytes.Buffer
			Ensure(&stderr, resolve)

			want := tt.wantTemp(root, inherited, dataDir)
			// The redirect is what is under test, so read the process temp
			// directory instead of the test's own.
			assert.Equal(t, want, os.TempDir()) //nolint:usetesting // asserts the redirect
			if len(tt.wantOutput) == 0 {
				assert.Empty(t, stderr.String())
			}
			for _, fragment := range tt.wantOutput {
				assert.Contains(t, stderr.String(), fragment)
			}
			if want != inherited {
				f, err := os.CreateTemp("", "after-redirect-*") //nolint:usetesting // asserts the redirect
				require.NoError(t, err)
				require.NoError(t, f.Close())
				assert.Equal(t, want, filepath.Dir(f.Name()))
			}
		})
	}
}

func TestEnsureResolvesRelativeDataDir(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	resolve := resolver(t, "data")
	setEnv(t, filepath.Join(root, "missing"))

	var stderr bytes.Buffer
	Ensure(&stderr, resolve)

	got := os.TempDir() //nolint:usetesting // asserts the redirect
	require.True(t, filepath.IsAbs(got), "temp dir %q is relative", got)
	gotInfo, err := os.Stat(got)
	require.NoError(t, err)
	wantInfo, err := os.Stat(filepath.Join(root, "data", "tmp"))
	require.NoError(t, err)
	assert.True(t, os.SameFile(wantInfo, gotInfo),
		"temp dir %q is not <cwd>/data/tmp", got)
}

func TestCreateTempRecoversFromDeletedTempDir(t *testing.T) {
	root := t.TempDir()
	inherited := filepath.Join(root, "tmp")
	require.NoError(t, os.Mkdir(inherited, 0o700))
	dataDir := filepath.Join(root, "data")
	resolve := resolver(t, dataDir)
	setEnv(t, inherited)
	Ensure(io.Discard, resolve)

	first, err := CreateTemp("first-*")
	require.NoError(t, err)
	require.NoError(t, first.Close())
	assert.Equal(t, inherited, filepath.Dir(first.Name()))

	// The daemon outlives the directory it probed at startup.
	require.NoError(t, os.RemoveAll(inherited))

	second, err := CreateTemp("second-*")
	require.NoError(t, err)
	require.NoError(t, second.Close())
	assert.Equal(t, filepath.Join(dataDir, "tmp"), filepath.Dir(second.Name()))
}

func TestCreateTempWithoutDataDirReturnsError(t *testing.T) {
	root := t.TempDir()
	missing := filepath.Join(root, "missing")
	resolver(t, "")
	setEnv(t, missing)
	Ensure(io.Discard, nil)

	_, err := CreateTemp("x-*")
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestCreateTempKeepsOtherErrors(t *testing.T) {
	root := t.TempDir()
	resolve := resolver(t, filepath.Join(root, "data"))
	setEnv(t, root)
	Ensure(io.Discard, resolve)

	_, err := CreateTemp("bad" + string(os.PathSeparator) + "*")
	require.Error(t, err)
	assert.Equal(t, root, os.TempDir()) //nolint:usetesting // asserts no redirect
}
