package account

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const maxSymlinkDepth = 40

// PathsOverlapOrNest canonicalizes both paths (resolving existing ancestors,
// symlinks, and dangling symlink targets) and reports whether a and b are equal,
// case-insensitively equal, or nested in either direction.
func PathsOverlapOrNest(a, b string) (bool, error) {
	if a == "" || b == "" {
		return false, fmt.Errorf("%w: path must not be empty", ErrInvalidInput)
	}
	ca, err := canonicalPath(a)
	if err != nil {
		return false, err
	}
	cb, err := canonicalPath(b)
	if err != nil {
		return false, err
	}
	return pathsOverlapCanonical(ca, cb), nil
}

func pathsOverlapCanonical(ca, cb string) bool {
	la := strings.ToLower(filepath.Clean(ca))
	lb := strings.ToLower(filepath.Clean(cb))
	if la == lb {
		return true
	}
	sep := string(filepath.Separator)
	if !strings.HasSuffix(la, sep) {
		la += sep
	}
	if !strings.HasSuffix(lb, sep) {
		lb += sep
	}
	return strings.HasPrefix(lb, la) || strings.HasPrefix(la, lb)
}

func canonicalPath(raw string) (string, error) {
	if raw == "" || strings.ContainsRune(raw, 0) {
		return "", fmt.Errorf("%w: invalid path %q", ErrInvalidInput, raw)
	}
	abs := raw
	if !filepath.IsAbs(abs) {
		wd, err := os.Getwd()
		if err != nil {
			return "", fmt.Errorf("account: getwd: %w", err)
		}
		abs = wd + string(filepath.Separator) + abs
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
			return "", fmt.Errorf("account: lstat %q: %w", next, err)
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			target, err := os.Readlink(next)
			if err != nil {
				return "", fmt.Errorf("account: readlink %q: %w", next, err)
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

func vendorDirName(p Provider) (string, error) {
	switch p {
	case ProviderCodex:
		return "codex_home", nil
	case ProviderAgy:
		return "agy_gemini", nil
	case ProviderGrok:
		return "grok_home", nil
	case ProviderClaude:
		return "claude_config", nil
	case ProviderGemini:
		return "gemini_home", nil
	default:
		return "", fmt.Errorf("%w: %q", ErrUnsupportedProvider, p)
	}
}

func nativeRelDir(p Provider) (string, error) {
	switch p {
	case ProviderCodex:
		return ".codex", nil
	case ProviderAgy:
		return ".gemini", nil
	case ProviderGrok:
		return ".grok", nil
	case ProviderClaude:
		return ".claude", nil
	case ProviderGemini:
		return ".gemini", nil
	default:
		return "", fmt.Errorf("%w: %q", ErrUnsupportedProvider, p)
	}
}

func resolveHomeRoot(configured string) (string, error) {
	root := configured
	if root == "" {
		root = os.Getenv("IANUS_HOME")
	}
	if root == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("account: resolve home dir: %w", err)
		}
		root = filepath.Join(home, ".codices")
	}
	if err := rejectLeafSymlink(root); err != nil {
		return "", err
	}
	return canonicalPath(root)
}

func rejectLeafSymlink(p string) error {
	clean := filepath.Clean(p)
	fi, err := os.Lstat(clean) //nolint:gosec // G703: checking leaf symlink refusal by design
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("account: lstat %q: %w", clean, err)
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

// checkNoSymlinkSubtree checks every existing segment under base down to target
// (inclusive) and rejects any symlink component without mutating disk.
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

type isolatedLayout struct {
	vendorHome string
	homeDir    string
	xdgRoot    string
	xdgConfig  string
	xdgData    string
	xdgCache   string
	xdgState   string
	tmpDir     string
}

func computeIsolatedLayout(profileDir string, p Provider) (isolatedLayout, error) {
	vName, err := vendorDirName(p)
	if err != nil {
		return isolatedLayout{}, err
	}
	xdgRoot := filepath.Join(profileDir, "xdg")
	return isolatedLayout{
		vendorHome: filepath.Join(profileDir, vName),
		homeDir:    filepath.Join(profileDir, "home"),
		xdgRoot:    xdgRoot,
		xdgConfig:  filepath.Join(xdgRoot, "config"),
		xdgData:    filepath.Join(xdgRoot, "data"),
		xdgCache:   filepath.Join(xdgRoot, "cache"),
		xdgState:   filepath.Join(xdgRoot, "state"),
		tmpDir:     filepath.Join(profileDir, "tmp"),
	}, nil
}

func checkIsolatedLayoutNoSymlinks(base, profileDir string, p Provider) error {
	if err := checkNoSymlinkSubtree(base, profileDir); err != nil {
		return err
	}
	layout, err := computeIsolatedLayout(profileDir, p)
	if err != nil {
		return err
	}
	for _, dir := range []string{
		layout.vendorHome,
		layout.homeDir,
		layout.xdgRoot,
		layout.xdgConfig,
		layout.xdgData,
		layout.xdgCache,
		layout.xdgState,
		layout.tmpDir,
	} {
		if err := rejectLeafSymlink(dir); err != nil {
			return err
		}
	}
	return nil
}

func ensureIsolatedDirs(base, profileDir string, p Provider) (isolatedLayout, error) {
	layout, _, err := ensureIsolatedDirsTracked(base, profileDir, p)
	return layout, err
}

// ensureIsolatedDirsTracked creates the isolated 0o700 directory tree and
// returns every directory created by this call in creation order. On error it
// rolls back the newly created directories in reverse order via os.Remove.
func ensureIsolatedDirsTracked(base, profileDir string, p Provider) (isolatedLayout, []string, error) {
	layout, err := computeIsolatedLayout(profileDir, p)
	if err != nil {
		return isolatedLayout{}, nil, err
	}
	var created []string
	if err := ensureDirTreeNoFollowTracked(base, profileDir, &created); err != nil {
		removeCreatedDirs(created)
		return isolatedLayout{}, nil, err
	}
	for _, dir := range []string{
		layout.vendorHome,
		layout.homeDir,
		layout.xdgRoot,
		layout.xdgConfig,
		layout.xdgData,
		layout.xdgCache,
		layout.xdgState,
		layout.tmpDir,
	} {
		made, err := ensureDirNoFollowTracked(dir)
		if made {
			created = append(created, dir)
		}
		if err != nil {
			removeCreatedDirs(created)
			return isolatedLayout{}, nil, err
		}
	}
	return layout, created, nil
}

func removeCreatedDirs(dirs []string) {
	for i := len(dirs) - 1; i >= 0; i-- {
		_ = os.Remove(dirs[i])
	}
}

func ensureDirTreeNoFollowTracked(base, target string, created *[]string) error {
	curBase := base
	rel, err := filepath.Rel(curBase, target)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		curBase, err = existingCanonicalAncestor(target)
		if err != nil {
			return err
		}
		rel, err = filepath.Rel(curBase, target)
		if err != nil {
			return fmt.Errorf("account: rel %q from %q: %w", target, curBase, err)
		}
	}
	if rel == "." {
		made, err := ensureDirNoFollowTracked(target)
		if made {
			*created = append(*created, target)
		}
		return err
	}
	// If curBase already exists (e.g., /private/tmp or HomeRoot), verify it
	// without chmodding shared parents; create missing segments with 0o700.
	if _, statErr := os.Lstat(curBase); statErr == nil { //nolint:gosec // G703: checking pre-existing ancestor before O_NOFOLLOW verify.
		if err := verifyDirNoFollow(curBase); err != nil {
			return err
		}
	} else if errors.Is(statErr, os.ErrNotExist) {
		parent, err := existingCanonicalAncestor(curBase)
		if err != nil {
			return err
		}
		if err := verifyDirNoFollow(parent); err != nil {
			return err
		}
		if err := ensureSegmentsTracked(parent, curBase, created); err != nil {
			return err
		}
	} else {
		return fmt.Errorf("account: lstat %q: %w", curBase, statErr)
	}
	return ensureSegmentsTracked(curBase, target, created)
}

func ensureSegmentsTracked(parent, target string, created *[]string) error {
	rel, err := filepath.Rel(parent, target)
	if err != nil {
		return fmt.Errorf("account: rel %q from %q: %w", target, parent, err)
	}
	cur := parent
	for _, seg := range strings.Split(rel, string(filepath.Separator)) {
		if seg == "" || seg == "." {
			continue
		}
		cur = filepath.Join(cur, seg)
		made, err := ensureDirNoFollowTracked(cur)
		if made {
			*created = append(*created, cur)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func existingCanonicalAncestor(target string) (string, error) {
	cur := filepath.Clean(target)
	for {
		_, err := os.Lstat(cur) //nolint:gosec // G703: walking up to existing ancestor path.
		if err == nil {
			return cur, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("account: lstat %q: %w", cur, err)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return cur, nil
		}
		cur = parent
	}
}
