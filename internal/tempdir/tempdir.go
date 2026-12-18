// Package tempdir keeps the process temp directory usable for the lifetime of
// a long-running daemon.
package tempdir

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sync"
)

// fallbackDirName is the data-dir subdirectory used for temporary files
// when the inherited temp directory is unusable.
const fallbackDirName = "tmp"

var (
	// mu serializes re-probes so concurrent callers that all hit a deleted
	// temp directory redirect it once, and guards resolveDataDir.
	mu sync.Mutex
	// resolveDataDir is the resolver Ensure was last given. CreateTemp reuses
	// it to re-probe. The caller passes it in because internal/config
	// imports the packages that call CreateTemp.
	resolveDataDir func() (string, error)
)

// Ensure redirects temporary files into the data directory when the
// inherited temp directory cannot be written. SQLite writes statement
// journals and sort spills there, and on Windows it uses TMP/TEMP without
// checking them, so a sandbox that hands child processes an unusable temp
// directory makes every session write fail with "unable to open database
// file". The redirect also covers os.CreateTemp spools and is inherited by
// the sync worker, daemon, and other child processes.
//
// resolve returns the data directory and is remembered so CreateTemp can
// repeat the probe later.
func Ensure(stderr io.Writer, resolve func() (string, error)) {
	mu.Lock()
	defer mu.Unlock()
	resolveDataDir = resolve
	ensureLocked(stderr)
}

func ensureLocked(stderr io.Writer) {
	current := os.TempDir()
	probeErr := probeWritableDir(current)
	if probeErr == nil {
		return
	}
	if resolveDataDir == nil {
		fmt.Fprintf(stderr,
			"warning: temp directory %s is not writable (%v), "+
				"and no data directory is configured\n",
			current, probeErr)
		return
	}
	dataDir, err := resolveDataDir()
	if err != nil {
		fmt.Fprintf(stderr,
			"warning: temp directory %s is not writable (%v), "+
				"and the data directory could not be resolved: %v\n",
			current, probeErr, err)
		return
	}
	// Child processes such as the raw parser sandbox require absolute temp
	// paths, and a relative one would move with the working directory.
	fallback, err := filepath.Abs(filepath.Join(dataDir, fallbackDirName))
	if err != nil {
		fmt.Fprintf(stderr,
			"warning: temp directory %s is not writable (%v), "+
				"and the fallback path could not be resolved: %v\n",
			current, probeErr, err)
		return
	}
	err = os.MkdirAll(fallback, 0o700)
	if err == nil {
		err = probeWritableDir(fallback)
	}
	if err != nil {
		fmt.Fprintf(stderr,
			"warning: temp directory %s is not writable (%v), "+
				"and the fallback %s is not writable either: %v\n",
			current, probeErr, fallback, err)
		return
	}
	for _, key := range envVars() {
		if err := os.Setenv(key, fallback); err != nil {
			fmt.Fprintf(stderr, "warning: setting %s: %v\n", key, err)
			return
		}
	}
	fmt.Fprintf(stderr,
		"warning: temp directory %s is not writable (%v); using %s\n",
		current, probeErr, fallback)
}

// CreateTemp is os.CreateTemp in the process temp directory. Sandbox and
// launcher temp roots are deleted while a daemon keeps running, and the
// startup probe in Ensure cannot see that. When the directory has
// disappeared, CreateTemp repeats the probe (redirecting to the data
// directory when needed) and retries once, so one deleted directory does not
// fail every later sync pass.
func CreateTemp(pattern string) (*os.File, error) {
	file, err := os.CreateTemp("", pattern)
	if err == nil || !errors.Is(err, fs.ErrNotExist) {
		return file, err
	}
	mu.Lock()
	ensureLocked(os.Stderr)
	mu.Unlock()
	return os.CreateTemp("", pattern)
}

// envVars lists the variables os.TempDir and SQLite read for the
// temp directory on this platform. On Windows, os.TempDir in a process
// running as SYSTEM reads SystemTemp instead of TMP and TEMP.
func envVars() []string {
	if runtime.GOOS == "windows" {
		return []string{"TMP", "TEMP", "SystemTemp"}
	}
	return []string{"TMPDIR"}
}

func probeWritableDir(dir string) error {
	f, err := os.CreateTemp(dir, ".agentsview-probe-*")
	if err != nil {
		return err
	}
	name := f.Name()
	closeErr := f.Close()
	removeErr := os.Remove(name)
	if closeErr != nil {
		return closeErr
	}
	return removeErr
}
