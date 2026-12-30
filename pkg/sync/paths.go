package sync

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const maxSymlinkDepth = 40

func ensureHomeAndDest(homeRoot, destRoot string) error {
	ancestor, err := existingCanonicalAncestor(homeRoot)
	if err != nil {
		return err
	}
	if _, statErr := os.Lstat(homeRoot); errors.Is(statErr, os.ErrNotExist) {
		if err := ensureDirTreeNoFollow(ancestor, homeRoot); err != nil {
			return err
		}
	} else if statErr != nil {
		return fmt.Errorf("sync: lstat %q: %w", homeRoot, statErr)
	}
	return ensureDirTreeNoFollow(homeRoot, destRoot)
}

func ensureDirTreeNoFollow(base, target string) error {
	rel, err := filepath.Rel(base, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%w: target %q escapes base %q", ErrPathOverlap, target, base)
	}
	if err := ensureDirNoFollow(base, false); err != nil {
		return err
	}
	if rel == "." {
		return nil
	}
	cur := base
	for _, seg := range strings.Split(rel, string(filepath.Separator)) {
		if seg == "" || seg == "." {
			continue
		}
		cur = filepath.Join(cur, seg)
		if err := ensureDirNoFollow(cur, true); err != nil {
			return err
		}
	}
	return nil
}

func existingCanonicalAncestor(target string) (string, error) {
	cur := filepath.Clean(target)
	for {
		_, err := os.Lstat(cur)
		if err == nil {
			return cur, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("sync: lstat %q: %w", cur, err)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return cur, nil
		}
		cur = parent
	}
}

func rejectLeafSymlink(p string) error {
	clean := filepath.Clean(p)
	fi, err := os.Lstat(clean) //nolint:gosec // G703: checking leaf symlink refusal by design
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("sync: lstat %q: %w", clean, err)
	}
	isLink, err := isReparsePath(clean, fi)
	if err != nil {
		return err
	}
	if isLink {
		return fmt.Errorf("%w: %q", ErrSymlinkRefused, clean)
	}
	return nil
}

func checkNoSymlinkSubtree(base, target string) error {
	rel, err := filepath.Rel(base, target)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") {
		return rejectLeafSymlink(target)
	}
	if err := rejectLeafSymlink(base); err != nil {
		return err
	}
	cur := base
	for _, seg := range strings.Split(rel, string(filepath.Separator)) {
		if seg == "" || seg == "." {
			continue
		}
		cur = filepath.Join(cur, seg)
		if err := rejectLeafSymlink(cur); err != nil {
			return err
		}
	}
	return nil
}

func canonicalPath(raw string) (string, error) {
	if raw == "" || strings.ContainsRune(raw, 0) {
		return "", fmt.Errorf("%w: invalid path %q", ErrInvalidInput, raw)
	}
	abs := raw
	if !filepath.IsAbs(abs) {
		wd, err := os.Getwd()
		if err != nil {
			return "", fmt.Errorf("sync: getwd: %w", err)
		}
		abs = filepath.Join(wd, abs)
	}
	return resolveSymlinksAbs(abs, 0)
}

func resolveSymlinksAbs(p string, depth int) (string, error) {
	if depth > maxSymlinkDepth {
		return "", fmt.Errorf("%w: symlink loop resolving %q", ErrSymlinkRefused, p)
	}
	sep := string(filepath.Separator)
	if sep != "/" {
		p = strings.ReplaceAll(p, "/", sep)
	}
	vol := filepath.VolumeName(p)
	rest := p[len(vol):]
	cur := vol + sep
	parts := strings.Split(strings.TrimPrefix(rest, sep), sep)
	for i, seg := range parts {
		switch seg {
		case "", ".":
			continue
		case "..":
			cur = filepath.Dir(cur)
			continue
		}
		next := filepath.Join(cur, seg)
		fi, err := os.Lstat(next) //nolint:gosec // G703: canonicalizing and refusing symlinks by design
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				rem := make([]string, 0, len(parts)-i+1)
				rem = append(rem, cur)
				rem = append(rem, parts[i:]...)
				return filepath.Clean(filepath.Join(rem...)), nil
			}
			return "", fmt.Errorf("sync: lstat %q: %w", next, err)
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			target, err := os.Readlink(next)
			if err != nil {
				return "", fmt.Errorf("sync: readlink %q: %w", next, err)
			}
			if !filepath.IsAbs(target) {
				if targetVol := filepath.VolumeName(target); targetVol == "" && strings.HasPrefix(target, sep) {
					target = filepath.VolumeName(cur) + target
				} else {
					target = cur + sep + target
				}
			}
			if i+1 < len(parts) {
				target = target + sep + strings.Join(parts[i+1:], sep)
			}
			return resolveSymlinksAbs(target, depth+1)
		}
		cur = next
	}
	return filepath.Clean(cur), nil
}
