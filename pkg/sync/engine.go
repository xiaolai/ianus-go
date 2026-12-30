package sync

import (
	"context"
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
