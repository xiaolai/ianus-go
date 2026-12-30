package sync

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
)

const maxAccountIDLen = 128

var validAccountIDRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

// POSIX rename(2) / Windows MoveFileEx lack atomic target-inode CAS; uncooperative
// replace-by-rename or post-check writes via an open fd remain OS limits.
var osRename = os.Rename

type resolvedPaths struct {
	sourceDir string
	homeRoot  string
	destRoot  string
	maxBytes  int64
	redactor  *activity.Redactor
}

type plannedEntry struct {
	item         Item
	data         []byte
	destPath     string
	destExists   bool
	destDigest   string
	srcPathHash  string
	destPathHash string
	hasCP        bool
	cp           Checkpoint
	saveCPOnly   bool
}

// Preview inspects NativeDir and existing destination state strictly read-only.
// It performs zero writes, mkdirs, chmods, or temp-file creations.
func Preview(ctx context.Context, req Request) (Plan, error) {
	if err := ctx.Err(); err != nil {
		return Plan{}, err
	}
	rp, err := validateAndResolve(req)
	if err != nil {
		return Plan{}, err
	}
	entries, err := buildPlanEntries(ctx, req, rp, false)
	if err != nil {
		return Plan{}, err
	}
	plan := Plan{
		Provider:  req.Provider,
		AccountID: req.AccountID,
		SourceDir: rp.sourceDir,
		DestRoot:  rp.destRoot,
		Items:     make([]Item, 0, len(entries)),
	}
	for _, e := range entries {
		plan.Items = append(plan.Items, e.item)
		switch e.item.Action {
		case ActionCopy:
			plan.ToCopy++
		case ActionUpdate:
			plan.ToUpdate++
		case ActionSkipUnchanged, ActionSkipPolicy:
			plan.Skipped++
		case ActionDeny:
			plan.Denied++
		case ActionConflict:
			plan.Conflicts++
		}
	}
	return plan, nil
}

// Sync performs a strictly one-way, non-secret copy from req.NativeDir into
// <HomeRoot>/engines/<Provider>/<AccountID>/. Conflicts abort before any write
// when req.Force is false, returning the populated Result alongside ErrConflict.
func Sync(ctx context.Context, req Request) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	rp, err := validateAndResolve(req)
	if err != nil {
		return Result{}, err
	}
	unlock, err := acquireSyncLock(ctx, rp.homeRoot, req.Provider, req.AccountID)
	if err != nil {
		return Result{}, err
	}
	defer unlock()

	entries, err := buildPlanEntries(ctx, req, rp, true)
	if err != nil {
		return Result{}, err
	}

	res := Result{
		Provider:  req.Provider,
		AccountID: req.AccountID,
		SourceDir: rp.sourceDir,
		DestRoot:  rp.destRoot,
		Items:     make([]Item, 0, len(entries)),
	}
	for _, e := range entries {
		if e.item.Action == ActionConflict {
			res.Conflicts++
		}
	}
	if res.Conflicts > 0 && !req.Force {
		for _, e := range entries {
			res.Items = append(res.Items, e.item)
			switch e.item.Action {
			case ActionSkipUnchanged, ActionSkipPolicy:
				res.Skipped++
			case ActionDeny:
				res.Denied++
			case ActionCopy, ActionUpdate, ActionConflict:
				// No writes executed while conflicts remain unforced.
			}
		}
		return res, fmt.Errorf("%w: %d conflicting destination file(s)", ErrConflict, res.Conflicts)
	}

	needDest := false
	for _, e := range entries {
		if e.item.Action == ActionCopy || e.item.Action == ActionUpdate {
			needDest = true
			break
		}
	}
	if needDest {
		if err := ensureHomeAndDest(rp.homeRoot, rp.destRoot); err != nil {
			return res, err
		}
	}

	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		switch e.item.Action {
		case ActionCopy, ActionUpdate:
			if err := ensureDirTreeNoFollow(rp.destRoot, filepath.Dir(e.destPath)); err != nil {
				return res, err
			}
			if err := atomicWriteNoFollow(e.destPath, e.data, e.item.SourceDigest, e.destExists, e.destDigest, req.Force); err != nil {
				if errors.Is(err, ErrConflict) {
					e.item.Action = ActionConflict
					if e.destExists {
						e.item.Reason = ReasonDestModified
					} else {
						e.item.Reason = ReasonDestUnverified
					}
					res.Conflicts++
					res.Items = append(res.Items, e.item)
				}
				return res, err
			}
			if err := saveCheckpoint(ctx, req, e); err != nil {
				return res, err
			}
			if e.item.Action == ActionCopy {
				res.Copied++
			} else {
				res.Updated++
			}
		case ActionSkipUnchanged:
			if e.saveCPOnly {
				if err := saveCheckpoint(ctx, req, e); err != nil {
					return res, err
				}
			}
			res.Skipped++
		case ActionSkipPolicy:
			res.Skipped++
		case ActionDeny:
			res.Denied++
		case ActionConflict:
			res.Conflicts++
		}
		res.Items = append(res.Items, e.item)
	}
	return res, nil
}

func saveCheckpoint(ctx context.Context, req Request, e plannedEntry) error {
	if req.Checkpoints == nil {
		return nil
	}
	return req.Checkpoints.SaveCheckpoint(ctx, Checkpoint{
		CheckpointID:   e.item.CheckpointID,
		Provider:       string(req.Provider),
		AccountID:      req.AccountID,
		SourcePathHash: e.srcPathHash,
		CursorToken:    e.item.RelPath,
		ItemsImported:  1,
		LastDigest:     e.item.SourceDigest,
	})
}

func validateAndResolve(req Request) (resolvedPaths, error) {
	if !req.Provider.Valid() {
		return resolvedPaths{}, fmt.Errorf("%w: %q", ErrUnsupportedProvider, req.Provider)
	}
	if req.AccountID == "" || len(req.AccountID) > maxAccountIDLen ||
		req.AccountID == "." || req.AccountID == ".." || !validAccountIDRe.MatchString(req.AccountID) {
		return resolvedPaths{}, fmt.Errorf("%w: invalid account_id %q", ErrInvalidInput, req.AccountID)
	}
	if req.NativeDir == "" || req.HomeRoot == "" ||
		strings.ContainsRune(req.NativeDir, 0) || strings.ContainsRune(req.HomeRoot, 0) {
		return resolvedPaths{}, fmt.Errorf("%w: native_dir and home_root are required", ErrInvalidInput)
	}
	if req.MaxFileBytes < 0 {
		return resolvedPaths{}, fmt.Errorf("%w: max_file_bytes must be non-negative", ErrInvalidInput)
	}
	if err := rejectLeafSymlink(req.NativeDir); err != nil {
		return resolvedPaths{}, err
	}
	if err := rejectLeafSymlink(req.HomeRoot); err != nil {
		return resolvedPaths{}, err
	}
	srcDir, err := canonicalPath(req.NativeDir)
	if err != nil {
		return resolvedPaths{}, err
	}
	homeRoot, err := canonicalPath(req.HomeRoot)
	if err != nil {
		return resolvedPaths{}, err
	}
	destRoot := filepath.Join(homeRoot, "engines", string(req.Provider), req.AccountID)

	if overlap, oErr := account.PathsOverlapOrNest(srcDir, homeRoot); oErr != nil {
		return resolvedPaths{}, oErr
	} else if overlap {
		return resolvedPaths{}, fmt.Errorf("%w: native_dir %q overlaps home_root %q", ErrPathOverlap, srcDir, homeRoot)
	}
	if overlap, oErr := account.PathsOverlapOrNest(srcDir, destRoot); oErr != nil {
		return resolvedPaths{}, oErr
	} else if overlap {
		return resolvedPaths{}, fmt.Errorf("%w: native_dir %q overlaps dest_root %q", ErrPathOverlap, srcDir, destRoot)
	}

	fi, err := os.Lstat(srcDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return resolvedPaths{}, fmt.Errorf("%w: %q", ErrSourceNotFound, srcDir)
		}
		return resolvedPaths{}, fmt.Errorf("sync: lstat source %q: %w", srcDir, err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return resolvedPaths{}, fmt.Errorf("%w: %q", ErrSymlinkRefused, srcDir)
	}
	if !fi.IsDir() {
		return resolvedPaths{}, fmt.Errorf("%w: native_dir %q is not a directory", ErrInvalidInput, srcDir)
	}
	if err := verifyDirNoFollow(srcDir); err != nil {
		return resolvedPaths{}, err
	}
	if err := checkNoSymlinkSubtree(homeRoot, destRoot); err != nil {
		return resolvedPaths{}, err
	}

	maxBytes := req.MaxFileBytes
	if maxBytes == 0 {
		maxBytes = DefaultMaxFileBytes
	}
	redactor := req.Redactor
	if redactor == nil {
		redactor = activity.NewRedactor()
	}
	return resolvedPaths{
		sourceDir: srcDir,
		homeRoot:  homeRoot,
		destRoot:  destRoot,
		maxBytes:  maxBytes,
		redactor:  redactor,
	}, nil
}

func decideAction(
	srcDigest string,
	destExists bool,
	destDigest string,
	hasCP bool,
	cpDigest string,
	force bool,
) (Action, Reason, bool) {
	if !destExists {
		return ActionCopy, ReasonNewFile, false
	}
	if destDigest == srcDigest {
		if hasCP && cpDigest == srcDigest {
			return ActionSkipUnchanged, ReasonCheckpointMatch, false
		}
		return ActionSkipUnchanged, ReasonDestMatches, true
	}
	if hasCP && cpDigest == destDigest {
		return ActionUpdate, ReasonSourceUpdated, false
	}
	if force {
		return ActionUpdate, ReasonForcedOverwrite, false
	}
	if hasCP {
		return ActionConflict, ReasonDestModified, false
	}
	return ActionConflict, ReasonDestUnverified, false
}

// publishReplaceWithBackup protects non-forced overwrites by hardlinking the
// existing destination to a temporary backup before rename, verifying its
// SHA-256 against plannedDestDigest and confirming the inode matches destPath
// via os.SameFile.
func publishReplaceWithBackup(tmpPath, destPath, plannedDestDigest string, rejectLink func(string) error) error {
	if err := rejectLink(destPath); err != nil {
		return err
	}
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return fmt.Errorf("sync: rand backup suffix: %w", err)
	}
	backupPath := filepath.Join(filepath.Dir(destPath), ".ianus-backup-"+hex.EncodeToString(rnd[:])+".tmp")
	if err := os.Link(destPath, backupPath); err != nil { //nolint:gosec // G703: backup link inside verified destination directory
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: destination %q modified concurrently during sync", ErrConflict, destPath)
		}
		return fmt.Errorf("sync: backup link %q -> %q: %w", destPath, backupPath, err)
	}
	keepBackup := false
	defer func() {
		if !keepBackup {
			_ = os.Remove(backupPath) //nolint:gosec // G703: removing unique backup link inside verified destination directory
		}
	}()

	curDigest, curExists, curNonRegular, err := hashRegularNoFollow(backupPath)
	if err != nil {
		return err
	}
	if curNonRegular {
		return fmt.Errorf("%w: destination %q is not a regular file", ErrInvalidInput, destPath)
	}
	if !curExists || curDigest != plannedDestDigest {
		return fmt.Errorf("%w: destination %q modified concurrently during sync", ErrConflict, destPath)
	}
	destFI, err := os.Lstat(destPath) //nolint:gosec // G703: verifying destination inode before rename
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: destination %q modified concurrently during sync", ErrConflict, destPath)
		}
		return fmt.Errorf("sync: lstat dest %q: %w", destPath, err)
	}
	backupFI, err := os.Lstat(backupPath) //nolint:gosec // G703: verifying backup inode before rename
	if err != nil {
		return fmt.Errorf("sync: lstat backup %q: %w", backupPath, err)
	}
	if !os.SameFile(destFI, backupFI) {
		return fmt.Errorf("%w: destination %q replaced concurrently during sync", ErrConflict, destPath)
	}
	if err := osRename(tmpPath, destPath); err != nil { //nolint:gosec // G703: staged file inside verified destination directory
		if rErr := restoreBackupIfDisplaced(backupPath, destPath); rErr != nil {
			keepBackup = true
			return fmt.Errorf("sync: rename %q -> %q: %w (backup retained at %q: %v)", tmpPath, destPath, err, backupPath, rErr)
		}
		return fmt.Errorf("sync: rename %q -> %q: %w", tmpPath, destPath, err)
	}
	postDigest, postExists, postNonRegular, pErr := hashRegularNoFollow(backupPath)
	if pErr != nil || postNonRegular || !postExists || postDigest != plannedDestDigest {
		keepBackup = true
		if pErr != nil {
			return fmt.Errorf("%w: destination %q modified concurrently during sync (backup retained at %q): %w", ErrConflict, destPath, backupPath, pErr)
		}
		return fmt.Errorf("%w: destination %q modified concurrently during sync (backup retained at %q)", ErrConflict, destPath, backupPath)
	}
	return nil
}

func restoreBackupIfDisplaced(backupPath, destPath string) error {
	if _, err := os.Lstat(destPath); err == nil { //nolint:gosec // G703: checking whether destination still exists after rename failure
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.Link(backupPath, destPath); err == nil || errors.Is(err, os.ErrExist) { //nolint:gosec // G703: restoring displaced destination from backup link
		return nil
	}
	return os.Rename(backupPath, destPath) //nolint:gosec // G703: fallback restore of displaced destination
}
