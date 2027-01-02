package consts

import (
	"os"
	"path/filepath"
)

// Paths holds default runtime filesystem paths resolved lazily without side effects.
type Paths struct {
	HomeDir string
	DataDir string
	LogPath string
}

// DefaultPaths resolves default user-scoped paths on demand without creating directories.
func DefaultPaths() (Paths, error) {
	dir, err := os.UserHomeDir()
	if err != nil {
		return Paths{}, err
	}

	dataDir := filepath.Join(dir, ".tdl")
	return Paths{
		HomeDir: dir,
		DataDir: dataDir,
		LogPath: filepath.Join(dataDir, "log"),
	}, nil
}
