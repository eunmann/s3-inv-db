package server

import (
	"errors"
	"fmt"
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
// on it. The file itself stays behind.
const cacheLockFile = "server.lock"

// lockCacheDir locks dir, creating it if needed, until the returned file
// is closed or the process ends.
func lockCacheDir(dir string, logger zerolog.Logger) (*os.File, error) {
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

	return f, nil
}
