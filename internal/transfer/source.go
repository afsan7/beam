package transfer

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/afsan7/beam/internal/protocol"
)

// errSourceChanged marks a source file that changed after it was listed.
var errSourceChanged = errors.New("source changed")

// Plan is what a sender offers: the manifest and, for each entry, the local
// path it is read from.
type Plan struct {
	Manifest protocol.Manifest
	// Paths[i] is the local path for Manifest.Entries[i].
	Paths []string
}

// PlanFiles builds a plan for the given regular files, each sent under its
// base name. Symbolic links given directly are followed.
func PlanFiles(paths []string) (Plan, error) {
	var plan Plan
	seen := make(map[string]string, len(paths))
	for _, p := range paths {
		info, err := os.Stat(p)
		if err != nil {
			return Plan{}, err
		}
		if info.IsDir() {
			return Plan{}, fmt.Errorf("%s is a directory; directory transfer is not supported yet", p)
		}
		if !info.Mode().IsRegular() {
			return Plan{}, fmt.Errorf("%s is not a regular file", p)
		}
		name := filepath.Base(p)
		if err := protocol.ValidatePath(name); err != nil {
			return Plan{}, fmt.Errorf("cannot send %q: its name is not portable", p)
		}
		key := strings.ToLower(name)
		if prev, dup := seen[key]; dup {
			return Plan{}, fmt.Errorf("%s and %s would both be saved as %q; rename one or send them separately", prev, p, name)
		}
		seen[key] = p
		e := protocol.Entry{
			ID:    len(plan.Manifest.Entries),
			Path:  name,
			Size:  info.Size(),
			Mode:  uint32(info.Mode().Perm()),
			MTime: info.ModTime().UnixNano(),
		}
		plan.Manifest.Entries = append(plan.Manifest.Entries, e)
		plan.Manifest.Total += e.Size
		plan.Paths = append(plan.Paths, p)
	}
	if err := protocol.ValidateManifest(plan.Manifest); err != nil {
		return Plan{}, err
	}
	return plan, nil
}
