// Package sync implements a strictly one-way, non-secret native-to-home file
// sync engine with allowlist/denylist enforcement, activity.Redactor canary
// scanning, O_NOFOLLOW traversal refusal, and atomic SHA-256 staging.
package sync

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"

	"github.com/xiaolai/ianus-go/pkg/account"
	"github.com/xiaolai/ianus-go/pkg/activity"
)

// DefaultMaxFileBytes bounds individual synced files so oversized blobs cannot
// bypass canary scanning or exhaust memory.
const DefaultMaxFileBytes int64 = 16 * 1024 * 1024

// Error sentinels returned by Preview and Sync.
var (
	ErrInvalidInput        = errors.New("sync: invalid input")
	ErrUnsupportedProvider = errors.New("sync: unsupported provider")
	ErrUnsupportedPlatform = errors.New("sync: O_NOFOLLOW unavailable on this platform")
	ErrPathOverlap         = errors.New("sync: source and destination paths overlap or nest")
	ErrSymlinkRefused      = errors.New("sync: symlink path refused")
	ErrSourceNotFound      = errors.New("sync: native source directory not found")
	ErrConflict            = errors.New("sync: destination conflict detected")
)

// Action classifies the planned or executed sync operation for one relative path.
type Action string

const (
	ActionCopy          Action = "copy"
	ActionUpdate        Action = "update"
	ActionSkipUnchanged Action = "skip_unchanged"
	ActionSkipPolicy    Action = "skip_policy"
	ActionDeny          Action = "deny"
	ActionConflict      Action = "conflict"
)

// Reason explains why an Action was chosen.
type Reason string

const (
	ReasonNewFile          Reason = "new_file"
	ReasonDestMissing      Reason = "dest_missing"
	ReasonSourceUpdated    Reason = "source_updated"
	ReasonForcedOverwrite  Reason = "forced_overwrite"
	ReasonCheckpointMatch  Reason = "checkpoint_match"
	ReasonDestMatches      Reason = "dest_matches"
	ReasonNotAllowlisted   Reason = "not_allowlisted"
	ReasonSecretPath       Reason = "secret_path"
	ReasonSecretCanary     Reason = "secret_canary"
	ReasonBinaryOrOversize Reason = "binary_or_oversized"
	ReasonNonRegular       Reason = "non_regular_file"
	ReasonDestModified     Reason = "dest_modified_since_checkpoint"
	ReasonDestUnverified   Reason = "dest_exists_without_checkpoint"
)

// Checkpoint records provenance for one synced relative file without coupling
// pkg/sync to pkg/journal or database/sql.
type Checkpoint struct {
	CheckpointID   string
	Provider       string
	AccountID      string
	SourcePathHash string
	CursorToken    string
	ItemsImported  int64
	LastDigest     string
	UpdatedAt      int64
}

// CheckpointStore persists import provenance. Adapters wrap *journal.Store in
// higher layers (e.g. pkg/runtime) to keep pkg/sync storage-free.
type CheckpointStore interface {
	GetCheckpoint(ctx context.Context, checkpointID string) (Checkpoint, bool, error)
	SaveCheckpoint(ctx context.Context, cp Checkpoint) error
}

// Request configures Preview and Sync. Sync writes strictly one-way from
// NativeDir into <HomeRoot>/engines/<Provider>/<AccountID>/.
type Request struct {
	Provider     account.Provider
	AccountID    string
	NativeDir    string
	HomeRoot     string
	Force        bool
	MaxFileBytes int64
	Redactor     *activity.Redactor
	Checkpoints  CheckpointStore
}

// Item describes one candidate file evaluated during Preview or Sync.
type Item struct {
	RelPath      string `json:"rel_path"`
	Action       Action `json:"action"`
	Reason       Reason `json:"reason"`
	SourceDigest string `json:"source_digest,omitempty"`
	DestDigest   string `json:"dest_digest,omitempty"`
	CheckpointID string `json:"checkpoint_id,omitempty"`
	Size         int64  `json:"size,omitempty"`
	Detail       string `json:"detail,omitempty"`
}

// Plan is the read-only output of Preview.
type Plan struct {
	Provider  account.Provider `json:"provider"`
	AccountID string           `json:"account_id"`
	SourceDir string           `json:"source_dir"`
	DestRoot  string           `json:"dest_root"`
	Items     []Item           `json:"items"`
	ToCopy    int              `json:"to_copy"`
	ToUpdate  int              `json:"to_update"`
	Skipped   int              `json:"skipped"`
	Denied    int              `json:"denied"`
	Conflicts int              `json:"conflicts"`
}

// Result reports the outcome of Sync.
type Result struct {
	Provider  account.Provider `json:"provider"`
	AccountID string           `json:"account_id"`
	SourceDir string           `json:"source_dir"`
	DestRoot  string           `json:"dest_root"`
	Items     []Item           `json:"items"`
	Copied    int              `json:"copied"`
	Updated   int              `json:"updated"`
	Skipped   int              `json:"skipped"`
	Denied    int              `json:"denied"`
	Conflicts int              `json:"conflicts"`
}

// DigestBytes formats lowercase hex "sha256:<digest>" for data.
func DigestBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// PathHash computes a deterministic "sha256:<hex>" identifier for a canonical
// root directory paired with a slash-normalized relative path.
func PathHash(canonicalRoot, relSlash string) string {
	sum := sha256.Sum256([]byte(canonicalRoot + "\x00" + relSlash))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// CheckpointID derives a deterministic checkpoint identifier scoped to
// (provider, accountID, sourcePathHash, destPathHash).
func CheckpointID(provider account.Provider, accountID, sourcePathHash, destPathHash string) string {
	sum := sha256.Sum256([]byte(string(provider) + "\x00" + accountID + "\x00" + sourcePathHash + "\x00" + destPathHash))
	return "sync:" + hex.EncodeToString(sum[:])
}
