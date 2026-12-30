package sync

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
)

func buildPlanEntries(ctx context.Context, req Request, rp resolvedPaths, retainData bool) ([]plannedEntry, error) {
	var out []plannedEntry
	if err := walkSourceDir(ctx, req, rp, "", retainData, &out); err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].item.RelPath < out[j].item.RelPath
	})
	return out, nil
}

func walkSourceDir(
	ctx context.Context,
	req Request,
	rp resolvedPaths,
	relDir string,
	retainData bool,
	out *[]plannedEntry,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	absDir := rp.sourceDir
	if relDir != "" {
		absDir = filepath.Join(rp.sourceDir, filepath.FromSlash(relDir))
	}
	if err := verifyDirNoFollow(absDir); err != nil {
		return err
	}
	entries, err := os.ReadDir(absDir)
	if err != nil {
		return fmt.Errorf("sync: readdir %q: %w", absDir, err)
	}
	for _, de := range entries {
		name := de.Name()
		rel := name
		if relDir != "" {
			rel = path.Join(relDir, name)
		}
		absPath := filepath.Join(absDir, name)
		isLink, linkErr := isDirEntryReparse(absPath, de)
		if linkErr != nil {
			return linkErr
		}
		if isLink {
			if shouldEnterDir(req.Provider, rel) {
				return fmt.Errorf("%w: %q", ErrSymlinkRefused, absPath)
			}
			allowed, reason := ClassifyPath(req.Provider, rel)
			if allowed {
				return fmt.Errorf("%w: %q", ErrSymlinkRefused, absPath)
			}
			action := ActionSkipPolicy
			if reason == ReasonSecretPath {
				action = ActionDeny
			}
			*out = append(*out, plannedEntry{item: Item{RelPath: rel, Action: action, Reason: reason}})
			continue
		}

		if de.IsDir() {
			if IsSecretPath(rel) {
				*out = append(*out, plannedEntry{item: Item{RelPath: rel, Action: ActionDeny, Reason: ReasonSecretPath}})
				continue
			}
			if shouldEnterDir(req.Provider, rel) {
				if err := walkSourceDir(ctx, req, rp, rel, retainData, out); err != nil {
					return err
				}
				continue
			}
			*out = append(*out, plannedEntry{item: Item{RelPath: rel, Action: ActionSkipPolicy, Reason: ReasonNotAllowlisted}})
			continue
		}

		allowed, reason := ClassifyPath(req.Provider, rel)
		if !allowed {
			action := ActionSkipPolicy
			if reason == ReasonSecretPath {
				action = ActionDeny
			}
			*out = append(*out, plannedEntry{item: Item{RelPath: rel, Action: action, Reason: reason}})
			continue
		}

		entry, err := evaluateAllowedFile(ctx, req, rp, rel, absPath, retainData)
		if err != nil {
			return err
		}
		*out = append(*out, entry)
	}
	return nil
}

func evaluateAllowedFile(
	ctx context.Context,
	req Request,
	rp resolvedPaths,
	rel, absPath string,
	retainData bool,
) (plannedEntry, error) {
	data, size, tooLarge, nonRegular, err := readRegularNoFollow(absPath, rp.maxBytes)
	if err != nil {
		return plannedEntry{}, err
	}
	if nonRegular {
		return plannedEntry{item: Item{RelPath: rel, Action: ActionDeny, Reason: ReasonNonRegular}}, nil
	}
	if tooLarge {
		return plannedEntry{item: Item{
			RelPath: rel,
			Action:  ActionDeny,
			Reason:  ReasonBinaryOrOversize,
			Size:    size,
			Detail:  "file exceeds max_file_bytes",
		}}, nil
	}
	if ok, reason, detail := ScanContent(data, rp.redactor); !ok {
		return plannedEntry{item: Item{
			RelPath: rel,
			Action:  ActionDeny,
			Reason:  reason,
			Size:    size,
			Detail:  detail,
		}}, nil
	}

	srcDigest := DigestBytes(data)
	destPath := filepath.Join(rp.destRoot, filepath.FromSlash(rel))
	if err := checkNoSymlinkSubtree(rp.destRoot, destPath); err != nil {
		return plannedEntry{}, err
	}
	destDigest, destExists, destNonRegular, err := hashRegularNoFollow(destPath)
	if err != nil {
		return plannedEntry{}, err
	}
	if destNonRegular {
		return plannedEntry{}, fmt.Errorf("%w: destination %q is not a regular file", ErrInvalidInput, destPath)
	}

	srcHash := PathHash(rp.sourceDir, rel)
	destHash := PathHash(rp.destRoot, rel)
	cpID := CheckpointID(req.Provider, req.AccountID, srcHash, destHash)

	var (
		hasCP bool
		cp    Checkpoint
	)
	if req.Checkpoints != nil {
		cp, hasCP, err = req.Checkpoints.GetCheckpoint(ctx, cpID)
		if err != nil {
			return plannedEntry{}, err
		}
	}

	action, reason, saveCPOnly := decideAction(srcDigest, destExists, destDigest, hasCP, cp.LastDigest, req.Force)
	entry := plannedEntry{
		item: Item{
			RelPath:      rel,
			Action:       action,
			Reason:       reason,
			SourceDigest: srcDigest,
			DestDigest:   destDigest,
			CheckpointID: cpID,
			Size:         size,
		},
		destPath:     destPath,
		destExists:   destExists,
		destDigest:   destDigest,
		srcPathHash:  srcHash,
		destPathHash: destHash,
		hasCP:        hasCP,
		cp:           cp,
		saveCPOnly:   saveCPOnly,
	}
	if retainData && (action == ActionCopy || action == ActionUpdate) {
		entry.data = data
	}
	return entry, nil
}
