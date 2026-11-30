package transfer

import (
	"errors"
	"fmt"
	"io/fs"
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
	// Skipped describes entries inside folders that are not sent, such as
	// symbolic links, special files, and unreadable items, one line each.
	// Names are sanitized for printing.
	Skipped []string

	// infos[i] identifies the file planned for entry i, so the sender can
	// refuse a file that was replaced (for example by a link) afterwards.
	infos []fs.FileInfo
}

// PlanPaths builds a plan for the given files and folders. A file is sent
// under its base name; a folder is sent whole under its base name, with its
// subfolders (empty ones included) and regular files. Paths given directly
// may be symbolic links and are followed; symbolic links and special files
// inside folders are skipped and listed in Plan.Skipped.
func PlanPaths(paths []string) (Plan, error) {
	b := planBuilder{seen: map[string]string{}}
	for _, p := range paths {
		if err := b.add(p); err != nil {
			return Plan{}, err
		}
	}
	if err := protocol.ValidateManifest(b.plan.Manifest); err != nil {
		return Plan{}, err
	}
	return b.plan, nil
}

type planBuilder struct {
	plan Plan
	// seen maps case-folded manifest paths to the local path that claimed
	// them, so names that would collide on the receiver are caught here.
	seen map[string]string
}

func (b *planBuilder) add(p string) error {
	info, err := os.Stat(p)
	if err != nil {
		return err
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return err
	}
	name := filepath.Base(abs)
	if name == string(filepath.Separator) || name == "." || filepath.Dir(abs) == abs {
		return fmt.Errorf("cannot send %q: give a file or a folder inside it", p)
	}
	if err := protocol.ValidatePath(name); err != nil {
		return fmt.Errorf("cannot send %q: its name is not portable", p)
	}
	switch {
	case info.Mode().IsRegular():
		if err := readable(p); err != nil {
			return fmt.Errorf("cannot read %q: %w", p, err)
		}
		return b.entry(name, p, info)
	case info.IsDir():
		if strings.EqualFold(name, StagingDir) {
			return fmt.Errorf("cannot send a folder named %s (Beam uses that name while receiving); rename it first", StagingDir)
		}
		// A folder given directly may be a link; walk what it points to.
		real, err := filepath.EvalSymlinks(abs)
		if err != nil {
			return err
		}
		return b.walk(name, real)
	}
	return fmt.Errorf("%q is not a regular file or folder", p)
}

// walk adds folder root (sent as name) and everything below it, folders
// before their contents.
func (b *planBuilder) walk(name, root string) error {
	return filepath.WalkDir(root, func(local string, d fs.DirEntry, err error) error {
		if err != nil {
			if local == root {
				return err
			}
			// WalkDir reports an unlistable folder after it was added.
			b.drop(local)
			b.skip(local, "cannot be read")
			if d != nil && d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(root, local)
		if err != nil {
			return err
		}
		path := name
		if rel != "." {
			path = name + "/" + filepath.ToSlash(rel)
		}
		if err := protocol.ValidatePath(path); err != nil {
			b.skip(local, "its name is not portable")
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		switch t := d.Type(); {
		case t&fs.ModeSymlink != 0:
			b.skip(local, "symbolic link")
			return nil
		case t.IsDir(), t.IsRegular():
		default:
			b.skip(local, "not a regular file")
			return nil
		}
		info, err := d.Info()
		if err == nil && info.Mode().IsRegular() {
			err = readable(local)
		}
		if err != nil {
			b.skip(local, "cannot be read")
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		return b.entry(path, local, info)
	})
}

// readable checks that a planned file can be opened, so an unreadable file
// is caught before the receiver accepts rather than partway through.
func readable(local string) error {
	f, err := openSource(local)
	if err != nil {
		return err
	}
	return f.Close()
}

// drop removes the most recent entry if it was planned from local.
func (b *planBuilder) drop(local string) {
	n := len(b.plan.Paths)
	if n == 0 || b.plan.Paths[n-1] != local {
		return
	}
	m := &b.plan.Manifest
	delete(b.seen, strings.ToLower(m.Entries[n-1].Path))
	m.Total -= m.Entries[n-1].Size
	m.Entries = m.Entries[:n-1]
	b.plan.Paths = b.plan.Paths[:n-1]
	b.plan.infos = b.plan.infos[:n-1]
}

func (b *planBuilder) skip(local, why string) {
	b.plan.Skipped = append(b.plan.Skipped, fmt.Sprintf("%s (%s)", protocol.SanitizeText(local), why))
}

func (b *planBuilder) entry(path, local string, info fs.FileInfo) error {
	key := strings.ToLower(path)
	if prev, dup := b.seen[key]; dup {
		return fmt.Errorf("%q and %q would both be saved as %q; rename one or send them separately", prev, local, path)
	}
	b.seen[key] = local
	m := &b.plan.Manifest
	if len(m.Entries) >= protocol.MaxEntries {
		return fmt.Errorf("too many files and folders (the limit is %d)", protocol.MaxEntries)
	}
	e := protocol.Entry{ID: len(m.Entries), Path: path, Mode: uint32(info.Mode().Perm())}
	if info.IsDir() {
		e.Dir = true
	} else {
		e.Size = info.Size()
		e.MTime = info.ModTime().UnixNano()
		m.Total += e.Size
	}
	m.Entries = append(m.Entries, e)
	b.plan.Paths = append(b.plan.Paths, local)
	b.plan.infos = append(b.plan.infos, info)
	return nil
}
