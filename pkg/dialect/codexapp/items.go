package codexapp

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"hash"

	"github.com/xiaolai/ianus-go/pkg/dialect"
	"github.com/xiaolai/ianus-go/pkg/rpc"
)

const outputConflictMsg = "codexapp: agentMessage delta contradicted item/completed text"

type itemRecord struct {
	itemID          string
	phase           string
	completed       bool
	sawDelta        bool
	deltaHash       hash.Hash
	deltaBytes      int64
	itemTextPresent bool
	itemBytes       int64
	itemSHA256      string
	outputBuf       dialect.BoundedUTF8
	summaryBuf      dialect.BoundedUTF8
	buffersDropped  bool
	source          dialect.OutputSource
}

func (r *itemRecord) hasContent() bool {
	return r.itemBytes > 0 || r.deltaBytes > 0
}

func (r *itemRecord) deltaDigest() string {
	if r.deltaHash == nil {
		sum := sha256.Sum256(nil)
		return hex.EncodeToString(sum[:])
	}
	return hex.EncodeToString(r.deltaHash.Sum(nil))
}

func (r *itemRecord) dropBuffers() {
	r.outputBuf.Reset()
	r.summaryBuf.Reset()
	r.outputBuf = dialect.BoundedUTF8{}
	r.summaryBuf = dialect.BoundedUTF8{}
	r.buffersDropped = true
}

func (r *itemRecord) resetBuffersFrom(text string) {
	r.outputBuf = dialect.NewBoundedUTF8(dialect.MaxOutputBytes)
	r.summaryBuf = dialect.NewBoundedUTF8(dialect.MaxSummaryBytes)
	r.buffersDropped = false
	r.outputBuf.WriteString(text)
	r.summaryBuf.WriteString(text)
}

type itemWinner struct {
	itemID           string
	source           dialect.OutputSource
	output           string
	outputBytes      int64
	outputTruncated  bool
	summary          string
	summaryTruncated bool
}

type messageCompletedPayload struct {
	ThreadID      string                        `json:"threadId,omitempty"`
	TurnID        string                        `json:"turnId,omitempty"`
	ItemID        string                        `json:"itemId"`
	Phase         string                        `json:"phase,omitempty"`
	Text          *string                       `json:"text,omitempty"`
	TextPresent   bool                          `json:"text_present"`
	TextBytes     int64                         `json:"text_bytes"`
	TextTruncated bool                          `json:"text_truncated"`
	Source        dialect.OutputSource          `json:"source"`
	Conflict      *dialect.OutputConflictDetail `json:"conflict,omitempty"`
}

type itemTracker struct {
	items    map[string]*itemRecord
	order    []string
	conflict *dialect.OutputConflictDetail
}

func newItemTracker() *itemTracker {
	return &itemTracker{
		items: make(map[string]*itemRecord),
	}
}

func (t *itemTracker) ensure(itemID string) *itemRecord {
	if rec, ok := t.items[itemID]; ok {
		return rec
	}
	rec := &itemRecord{
		itemID:     itemID,
		outputBuf:  dialect.NewBoundedUTF8(dialect.MaxOutputBytes),
		summaryBuf: dialect.NewBoundedUTF8(dialect.MaxSummaryBytes),
	}
	t.items[itemID] = rec
	t.order = append(t.order, itemID)
	return rec
}

func (t *itemTracker) latchConflict(threadID, nativeTurnID string, rec *itemRecord, deltaSum string) *dialect.OutputConflictDetail {
	c := &dialect.OutputConflictDetail{
		ThreadID:     threadID,
		NativeTurnID: nativeTurnID,
		ItemID:       rec.itemID,
		DeltaSHA256:  deltaSum,
		DeltaBytes:   rec.deltaBytes,
		ItemSHA256:   rec.itemSHA256,
		ItemBytes:    rec.itemBytes,
	}
	if t.conflict == nil {
		t.conflict = c
	}
	return c
}

func (t *itemTracker) recordStarted(item itemEnvelope) {
	rec := t.ensure(item.ID)
	if item.Phase != "" {
		rec.phase = item.Phase
	}
	if rec.phase == "commentary" {
		rec.dropBuffers()
	}
}

func (t *itemTracker) recordDelta(threadID, nativeTurnID, itemID, delta string) {
	if delta == "" {
		return
	}
	rec := t.ensure(itemID)
	rec.sawDelta = true
	if rec.deltaHash == nil {
		rec.deltaHash = sha256.New()
	}
	_, _ = rec.deltaHash.Write([]byte(delta))
	rec.deltaBytes += int64(len(delta))

	if rec.itemTextPresent {
		deltaSum := rec.deltaDigest()
		if deltaSum != rec.itemSHA256 || rec.deltaBytes != rec.itemBytes {
			rec.source = dialect.OutputConflict
			t.latchConflict(threadID, nativeTurnID, rec, deltaSum)
			rec.dropBuffers()
		}
		return
	}
	if rec.phase != "commentary" && !rec.buffersDropped {
		rec.outputBuf.WriteString(delta)
		rec.summaryBuf.WriteString(delta)
	}
}

func (t *itemTracker) recordCompleted(threadID, nativeTurnID string, item itemEnvelope) messageCompletedPayload {
	rec := t.ensure(item.ID)
	if item.Phase != "" {
		rec.phase = item.Phase
	}
	rec.completed = true

	var itemConflict *dialect.OutputConflictDetail
	if item.Text != nil {
		text := *item.Text
		sum := sha256.Sum256([]byte(text))
		rec.itemSHA256 = hex.EncodeToString(sum[:])
		rec.itemBytes = int64(len(text))
		rec.itemTextPresent = true
		if rec.sawDelta {
			deltaSum := rec.deltaDigest()
			if deltaSum == rec.itemSHA256 && rec.deltaBytes == rec.itemBytes {
				rec.source = dialect.OutputVerified
			} else {
				rec.source = dialect.OutputConflict
				itemConflict = t.latchConflict(threadID, nativeTurnID, rec, deltaSum)
				rec.dropBuffers()
			}
		} else if rec.itemBytes > 0 {
			rec.source = dialect.OutputItemCompleted
		} else {
			rec.source = dialect.OutputNone
		}
		if rec.source != dialect.OutputConflict && rec.phase != "commentary" {
			rec.resetBuffersFrom(text)
		} else {
			rec.dropBuffers()
		}
	} else {
		if rec.sawDelta {
			rec.source = dialect.OutputDeltaOnly
		} else {
			rec.source = dialect.OutputNone
		}
		if rec.phase == "commentary" {
			rec.dropBuffers()
		}
	}

	t.pruneSuperseded()

	payload := messageCompletedPayload{
		ThreadID: threadID,
		TurnID:   nativeTurnID,
		ItemID:   item.ID,
		Phase:    rec.phase,
		Source:   rec.source,
	}
	if item.Text != nil {
		payload.TextPresent = true
		payload.TextBytes = rec.itemBytes
		if rec.source == dialect.OutputConflict {
			payload.Conflict = itemConflict
		} else {
			bounded := dialect.NewBoundedUTF8(dialect.MaxOutputBytes)
			bounded.WriteString(*item.Text)
			capped := bounded.String()
			payload.Text = &capped
			payload.TextTruncated = bounded.Truncated()
		}
	}
	return payload
}

func (t *itemTracker) pruneSuperseded() {
	bestIdx := -1
	bestTier := 0
	for i, id := range t.order {
		rec := t.items[id]
		if rec.phase == "commentary" || rec.source == dialect.OutputConflict {
			rec.dropBuffers()
			continue
		}
		if !rec.completed || !rec.hasContent() {
			continue
		}
		tier := itemTier(rec.phase)
		if tier >= bestTier {
			bestIdx = i
			bestTier = tier
		}
	}
	if bestIdx < 0 {
		return
	}
	for i := 0; i < bestIdx; i++ {
		rec := t.items[t.order[i]]
		if itemTier(rec.phase) <= bestTier {
			rec.dropBuffers()
		}
	}
}

func (t *itemTracker) winner() (itemWinner, bool) {
	var best *itemRecord
	bestTier := 0
	for _, id := range t.order {
		rec := t.items[id]
		tier := itemTier(rec.phase)
		if tier == 0 || !rec.hasContent() {
			continue
		}
		if best == nil || tier >= bestTier {
			best = rec
			bestTier = tier
		}
	}
	if best == nil {
		return itemWinner{}, false
	}
	src := best.source
	if src == "" {
		if best.sawDelta {
			src = dialect.OutputDeltaOnly
		} else {
			src = dialect.OutputNone
		}
	}
	outBytes := best.deltaBytes
	if best.itemTextPresent {
		outBytes = best.itemBytes
	}
	return itemWinner{
		itemID:           best.itemID,
		source:           src,
		output:           best.outputBuf.String(),
		outputBytes:      outBytes,
		outputTruncated:  best.outputBuf.Truncated(),
		summary:          best.summaryBuf.String(),
		summaryTruncated: best.summaryBuf.Truncated(),
	}, true
}

func (t *itemTracker) firstConflict() *dialect.OutputConflictDetail {
	if t == nil || t.conflict == nil {
		return nil
	}
	cp := *t.conflict
	return &cp
}

func itemTier(phase string) int {
	switch phase {
	case "final_answer":
		return 3
	case "":
		return 2
	case "commentary":
		return 0
	default:
		return 1
	}
}

func (c *Client) rawFrameScope(dir rpc.Direction, raw json.RawMessage) (sessionID, turnID string) {
	if dir != rpc.ServerToClient {
		return "", ""
	}
	var env struct {
		Params struct {
			ThreadID string `json:"threadId"`
			TurnID   string `json:"turnId"`
			Turn     struct {
				ID string `json:"id"`
			} `json:"turn"`
		} `json:"params"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return "", ""
	}
	p := env.Params
	if p.ThreadID == "" {
		return "", ""
	}
	nativeTurnID := p.TurnID
	if nativeTurnID == "" {
		nativeTurnID = p.Turn.ID
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if nativeTurnID != "" && c.isAbandonedOrCompletedLocked(p.ThreadID, nativeTurnID) {
		return "", ""
	}
	if pt := c.activeTurns[p.ThreadID]; pt != nil && !pt.done && nativeTurnID != "" && pt.nativeTurnID == nativeTurnID {
		return pt.sessionID, pt.turnID
	}
	return c.sessions[p.ThreadID], ""
}
