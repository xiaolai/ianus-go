package quota

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/xiaolai/ianus-go/pkg/state"
)

const (
	codexProbeClientName    = "ianus_go_probe"
	codexProbeClientVersion = "1.1.0"
	codexMaxModelPages      = 20
	codexKillGrace          = 500 * time.Millisecond
)

func (p *Prober) probeCodex(ctx context.Context, req ProbeRequest) Observation {
	if p.WarmCodexProbe != nil {
		payload, handled, err := p.WarmCodexProbe(ctx, req.Account.AccountID)
		if handled {
			if err != nil {
				return p.errObservation(req, SourceWarmRPC, AvailabilityError, err)
			}
			return p.buildCodexObservation(req, SourceWarmRPC, payload)
		}
	}

	if req.Account.Mode == state.IsolationIsolated && resolveProfileDir(req) == "" && req.Env == nil {
		obs := baseObservation(req, SourceCLIJSON)
		obs.Availability = AvailabilityUnconfigured
		obs.AccountStatus = &AccountStatusSnapshot{AuthState: state.AuthLoggedOut}
		return obs
	}

	payload, err := p.runCodexStdioProbe(ctx, req)
	if err != nil {
		avail := AvailabilityError
		if errors.Is(err, exec.ErrNotFound) {
			avail = AvailabilityUnavailable
		}
		return p.errObservation(req, SourceCLIJSON, avail, err)
	}
	return p.buildCodexObservation(req, SourceCLIJSON, payload)
}

func (p *Prober) buildCodexObservation(req ProbeRequest, src Source, payload CodexWarmPayload) Observation {
	obs := baseObservation(req, src)
	acctRes, err := ParseCodexAccountRead(payload.AccountReadJSON)
	if err != nil {
		obs.Availability = AvailabilityError
		obs.Error = p.sanitize(err.Error())
		return obs
	}
	obs.AccountStatus = acctRes.Status
	now := req.Now
	obs.ObservedAt = &now

	if !acctRes.AccountPresent {
		obs.Availability = AvailabilityUnconfigured
		return obs
	}
	obs.Availability = AvailabilityObserved

	if acctRes.AccountType == "chatgpt" && len(bytes.TrimSpace(payload.RateLimitsJSON)) > 0 {
		rl, rlErr := ParseCodexRateLimits(payload.RateLimitsJSON, req.LowBP)
		if rlErr != nil {
			obs.Availability = AvailabilityError
			obs.Error = p.sanitize(rlErr.Error())
			return obs
		}
		obs.Windows = rl.Windows
		obs.Balance = rl.Balance
	}

	if req.IncludeModels && len(bytes.TrimSpace(payload.ModelsJSON)) > 0 {
		if models, mErr := ParseCodexModels(payload.ModelsJSON); mErr == nil {
			obs.Models = models
		}
	}
	return obs
}

func (p *Prober) runCodexStdioProbe(ctx context.Context, req ProbeRequest) (CodexWarmPayload, error) {
	bin := p.CodexBinary
	if bin == "" {
		bin = "codex"
	}
	env := resolveBaseEnv(req)
	if req.Account.Mode == state.IsolationIsolated {
		dir := resolveProfileDir(req)
		if dir != "" {
			codexHome := filepath.Join(dir, "codex_home")
			if req.Profile != nil && req.Profile.VendorHome != "" {
				codexHome = req.Profile.VendorHome
			}
			env = setEnv(env, "CODEX_HOME", codexHome)
		}
	}

	cmd := exec.Command(bin, "app-server", "--listen", "stdio://") //nolint:gosec // G204: explicit codex CLI binary with static read-only args
	cmd.Env = env
	cmd.WaitDelay = codexKillGrace
	configureProcGroup(cmd)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return CodexWarmPayload{}, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return CodexWarmPayload{}, err
	}
	stderrBuf := &limitedBuffer{limit: DefaultMaxOutputBytes}
	cmd.Stderr = stderrBuf

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return CodexWarmPayload{}, err
	}

	pid := cmd.Process.Pid
	doneCh := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-ctx.Done():
			terminateGroup(pid, codexKillGrace, doneCh)
		case <-doneCh:
		}
	}()
	defer func() {
		_ = stdin.Close()
		close(doneCh)
		<-watchDone
		killGroupSoft(pid)
		waitCh := make(chan struct{})
		go func() {
			defer close(waitCh)
			_ = cmd.Wait()
		}()
		timer := time.NewTimer(codexKillGrace)
		select {
		case <-waitCh:
			timer.Stop()
		case <-timer.C:
			killGroupHard(pid)
			<-waitCh
		}
	}()

	rpc := &codexStdioClient{
		in:  stdin,
		out: bufio.NewReaderSize(stdout, 16*1024),
	}

	initParams := map[string]any{
		"clientInfo": map[string]string{
			"name":    codexProbeClientName,
			"version": codexProbeClientVersion,
		},
		"capabilities": map[string]bool{
			"experimentalApi": false,
		},
	}
	if _, err := rpc.call(ctx, 1, "initialize", initParams); err != nil {
		return CodexWarmPayload{}, codexRPCWrapErr("initialize", err, stderrBuf)
	}
	if err := rpc.notify("initialized", map[string]any{}); err != nil {
		return CodexWarmPayload{}, codexRPCWrapErr("initialized", err, stderrBuf)
	}

	acctRaw, err := rpc.call(ctx, 2, "account/read", map[string]bool{"refreshToken": false})
	if err != nil {
		return CodexWarmPayload{}, codexRPCWrapErr("account/read", err, stderrBuf)
	}
	payload := CodexWarmPayload{AccountReadJSON: acctRaw}

	acctRes, parseErr := ParseCodexAccountRead(acctRaw)
	if parseErr != nil {
		return payload, nil
	}
	nextID := 3
	if acctRes.AccountPresent && acctRes.AccountType == "chatgpt" {
		rlRaw, rlErr := rpc.call(ctx, nextID, "account/rateLimits/read", map[string]any{})
		nextID++
		if rlErr != nil {
			return payload, codexRPCWrapErr("account/rateLimits/read", rlErr, stderrBuf)
		}
		payload.RateLimitsJSON = rlRaw
	}

	if req.IncludeModels {
		if modelsRaw, mErr := fetchCodexModels(ctx, rpc, &nextID); mErr == nil {
			payload.ModelsJSON = modelsRaw
		}
	}
	return payload, nil
}

func fetchCodexModels(ctx context.Context, rpc *codexStdioClient, nextID *int) ([]byte, error) {
	var all []json.RawMessage
	cursor := ""
	seen := make(map[string]struct{})
	for range codexMaxModelPages {
		params := map[string]any{}
		if cursor != "" {
			params["cursor"] = cursor
		}
		id := *nextID
		*nextID++
		raw, err := rpc.call(ctx, id, "model/list", params)
		if err != nil {
			if len(all) > 0 {
				break
			}
			return nil, err
		}
		var page struct {
			Data       []json.RawMessage `json:"data"`
			Models     []json.RawMessage `json:"models"`
			NextCursor string            `json:"nextCursor"`
		}
		if err := json.Unmarshal(raw, &page); err != nil {
			break
		}
		items := page.Data
		if len(items) == 0 {
			items = page.Models
		}
		all = append(all, items...)
		if page.NextCursor == "" {
			break
		}
		if _, dup := seen[page.NextCursor]; dup {
			break
		}
		seen[page.NextCursor] = struct{}{}
		cursor = page.NextCursor
	}
	return json.Marshal(map[string]any{"data": all})
}

func codexRPCWrapErr(op string, err error, stderrBuf *limitedBuffer) error {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return err
	}
	stderr, _ := stderrBuf.snapshot()
	if s := bytes.TrimSpace(stderr); len(s) > 0 {
		return fmt.Errorf("codex %s: %w (%s)", op, err, string(s))
	}
	return fmt.Errorf("codex %s: %w", op, err)
}

type codexStdioClient struct {
	in  io.Writer
	out *bufio.Reader
}

func (c *codexStdioClient) notify(method string, params any) error {
	msg := map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
	}
	return c.writeLine(msg)
}

func (c *codexStdioClient) call(ctx context.Context, id int, method string, params any) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	msg := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	}
	if err := c.writeLine(msg); err != nil {
		return nil, err
	}
	wantID := fmt.Sprintf("%d", id)
	for {
		line, err := readBoundedLine(c.out, DefaultMaxOutputBytes)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			return nil, err
		}
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		var frame struct {
			ID     json.RawMessage `json:"id"`
			Result json.RawMessage `json:"result"`
			Error  *struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if err := json.Unmarshal(line, &frame); err != nil {
			continue
		}
		gotID := string(bytes.TrimSpace(frame.ID))
		if gotID != wantID {
			continue // skip interleaved notifications
		}
		if frame.Error != nil {
			return nil, fmt.Errorf("rpc error %d: %s", frame.Error.Code, frame.Error.Message)
		}
		return frame.Result, nil
	}
}

func (c *codexStdioClient) writeLine(v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	_, err = c.in.Write(data)
	return err
}

func readBoundedLine(r *bufio.Reader, maxBytes int) ([]byte, error) {
	var buf []byte
	for {
		frag, err := r.ReadSlice('\n')
		buf = append(buf, frag...)
		if len(buf) > maxBytes {
			return nil, fmt.Errorf("quota: json-rpc line exceeds %d bytes", maxBytes)
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil {
			if errors.Is(err, io.EOF) && len(buf) > 0 {
				return buf, nil
			}
			return nil, err
		}
		return buf, nil
	}
}
