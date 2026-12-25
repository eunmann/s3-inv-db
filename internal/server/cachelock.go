package server

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/eunmann/s3-inv-db/internal/filelock"
	"github.com/eunmann/s3-inv-db/pkg/format"
	"github.com/rs/zerolog"
)

// ErrCacheDirInUse is returned by Bootstrap when another server runs on
// the same cache directory.
var ErrCacheDirInUse = errors.New("another server is using this cache directory; stop it, or set a different --cache-dir")

// cacheLockFile is held locked in the cache directory while a server runs
// on it, and says whether that server was told to stop: one that dies
// leaves markRunning behind.
const cacheLockFile = "server.lock"

const (
	markRunning = "running\n"
	markStopped = "stopped\n"
)

// cacheLock is a server's hold on its cache directory. It ends with Close
// or the process.
type cacheLock struct {
	file *os.File
	// crashed: the last server on the directory died without being told
	// to stop.
	crashed bool
	running bool
}

// lockCacheDir locks dir, creating it if needed.
func lockCacheDir(dir string, logger zerolog.Logger) (*cacheLock, error) {
	if err := os.MkdirAll(dir, format.DirPerm); err != nil {
		return nil, fmt.Errorf("ensure cache dir %s: %w", dir, err)
	}
	f, err := os.OpenFile(filepath.Join(dir, cacheLockFile), os.O_RDWR|os.O_CREATE, format.FilePerm)
	if err != nil {
		return nil, fmt.Errorf("open cache dir lock: %w", err)
	}
	locked, err := filelock.Try(f)
	switch {
	case errors.Is(err, errors.ErrUnsupported):
		logger.Warn().Err(err).Msg("the cache volume has no file locks; run only one server on it")
	case err != nil:
		return nil, errors.Join(err, f.Close())
	case !locked:
		return nil, errors.Join(fmt.Errorf("%s: %w", dir, ErrCacheDirInUse), f.Close())
	}
	mark := make([]byte, len(markRunning))
	n, err := f.ReadAt(mark, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, errors.Join(fmt.Errorf("read cache dir lock: %w", err), f.Close())
	}

	return &cacheLock{file: f, crashed: string(mark[:n]) == markRunning}, nil
}

// markRunning records that a server runs, until markStopped.
func (l *cacheLock) markRunning() error {
	l.running = true

	return l.write(markRunning)
}

// markStopped records that the server was told to stop. A server that
// never got to run leaves the last one's mark.
func (l *cacheLock) markStopped() error {
	if !l.running {
		return nil
	}

	return l.write(markStopped)
}

// write replaces the mark; both are the same length.
func (l *cacheLock) write(mark string) error {
	if _, err := l.file.WriteAt([]byte(mark), 0); err != nil {
		return fmt.Errorf("mark cache dir: %w", err)
	}

	return nil
}

// Close releases the lock.
func (l *cacheLock) Close() error {
	if err := errors.Join(l.markStopped(), l.file.Close()); err != nil {
		return fmt.Errorf("release cache dir lock: %w", err)
	}

	return nil
}
