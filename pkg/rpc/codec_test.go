package rpc_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/xiaolai/ianus-go/pkg/rpc"
)

type pipeRWC struct {
	r io.ReadCloser
	w io.WriteCloser
}

func (p *pipeRWC) Read(b []byte) (int, error)  { return p.r.Read(b) }
func (p *pipeRWC) Write(b []byte) (int, error) { return p.w.Write(b) }
func (p *pipeRWC) Close() error {
	err1 := p.w.Close()
	err2 := p.r.Close()
	return errors.Join(err1, err2)
}

func newPipePair() (clientRWC *pipeRWC, peerRWC *pipeRWC) {
	c2pR, c2pW := io.Pipe()
	p2cR, p2cW := io.Pipe()
	return &pipeRWC{r: p2cR, w: c2pW}, &pipeRWC{r: c2pR, w: p2cW}
}

func TestCodexOmittedJSONRPCAndVersionValidation(t *testing.T) {
	clientRW, peerRW := newPipePair()
	defer func() { _ = peerRW.Close() }()

	notifCh := make(chan rpc.IncomingNotification, 4)
	malformedCh := make(chan error, 4)
	var frameDirs []rpc.Direction
	var frameMu sync.Mutex

	conn := rpc.NewConn(clientRW, rpc.ConnOptions{
		CodecMode: rpc.AllowOmittedVersion,
		OnNotification: func(n rpc.IncomingNotification) {
			notifCh <- n
		},
		OnMalformed: func(err error, _ json.RawMessage) {
			malformedCh <- err
		},
		OnFrame: func(dir rpc.Direction, _ json.RawMessage) {
			frameMu.Lock()
			frameDirs = append(frameDirs, dir)
			frameMu.Unlock()
		},
	})
	defer func() { _ = conn.Close() }()

	go func() {
		sc := bufio.NewScanner(peerRW)
		_, _ = io.WriteString(peerRW, `{"method":"remoteControl/status/changed","params":{"status":"disabled"},"emittedAtMs":1700000000000}`+"\n")
		_, _ = io.WriteString(peerRW, `{"jsonrpc":"1.0","method":"bad/version"}`+"\n")

		if sc.Scan() {
			var req struct {
				ID rpc.ID `json:"id"`
			}
			_ = json.Unmarshal(sc.Bytes(), &req)
			_, _ = fmt.Fprintf(peerRW, `{"id":%s,"result":{"codexHome":"/tmp/codex"}}`+"\n", req.ID.String())
		}
		if sc.Scan() {
			var req struct {
				ID rpc.ID `json:"id"`
			}
			_ = json.Unmarshal(sc.Bytes(), &req)
			_, _ = fmt.Fprintf(peerRW, `{"error":{"code":-32600,"message":"Invalid request"},"id":%s}`+"\n", req.ID.String())
		}
		_, _ = io.Copy(io.Discard, peerRW)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	var initRes struct {
		CodexHome string `json:"codexHome"`
	}
	if err := conn.Call(ctx, "initialize", map[string]any{"x": 1}, &initRes); err != nil {
		t.Fatalf("Call initialize: %v", err)
	}
	if initRes.CodexHome != "/tmp/codex" {
		t.Fatalf("codexHome = %q, want /tmp/codex", initRes.CodexHome)
	}

	err := conn.Call(ctx, "nonexistent/method", nil, nil)
	var rpcErr *rpc.RPCError
	if !errors.As(err, &rpcErr) || rpcErr.Code != rpc.CodeInvalidRequest {
		t.Fatalf("expected *RPCError(-32600), got %v", err)
	}
	if err := conn.Notify(ctx, "initialized", nil); err != nil {
		t.Fatalf("Notify initialized: %v", err)
	}

	select {
	case n := <-notifCh:
		if n.Method != "remoteControl/status/changed" {
			t.Fatalf("unexpected notification method %q", n.Method)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for notification")
	}

	select {
	case merr := <-malformedCh:
		if !errors.Is(merr, rpc.ErrInvalidJSON) {
			t.Fatalf("expected ErrInvalidJSON for bad version, got %v", merr)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for malformed error")
	}

	frameMu.Lock()
	defer frameMu.Unlock()
	if len(frameDirs) < 4 {
		t.Fatalf("expected >=4 observed frames, got %d", len(frameDirs))
	}
}

func TestStrictJSONRPC2RejectsOmittedVersion(t *testing.T) {
	clientRW, peerRW := newPipePair()
	defer func() { _ = peerRW.Close() }()

	malformedCh := make(chan error, 2)
	conn := rpc.NewConn(clientRW, rpc.ConnOptions{
		CodecMode: rpc.StrictJSONRPC2,
		OnMalformed: func(err error, _ json.RawMessage) {
			malformedCh <- err
		},
	})
	defer func() { _ = conn.Close() }()

	_, _ = io.WriteString(peerRW, `{"method":"missing/version"}`+"\n")

	select {
	case err := <-malformedCh:
		if !errors.Is(err, rpc.ErrInvalidJSON) {
			t.Fatalf("expected ErrInvalidJSON, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for strict version rejection")
	}
}

func TestIDTypesAndCorrelationKeySeparation(t *testing.T) {
	intID := rpc.IntID(1)
	strID := rpc.StringID("1")
	if intID == strID {
		t.Fatal("IntID(1) must not equal StringID(\"1\")")
	}
	k1 := rpc.CorrelationKey{Direction: rpc.ClientToServer, ID: intID}
	k2 := rpc.CorrelationKey{Direction: rpc.ClientToServer, ID: strID}
	k3 := rpc.CorrelationKey{Direction: rpc.ServerToClient, ID: intID}
	if k1 == k2 || k1 == k3 {
		t.Fatal("CorrelationKey failed to separate ID types or directions")
	}

	bInt, _ := json.Marshal(intID)
	bStr, _ := json.Marshal(strID)
	if string(bInt) != "1" || string(bStr) != `"1"` {
		t.Fatalf("wire encoding mismatch: int=%s str=%s", bInt, bStr)
	}
	var bad rpc.ID
	if err := bad.UnmarshalJSON([]byte("1.5")); err == nil {
		t.Fatal("expected fractional JSON ID to be rejected")
	}

	clientRW, peerRW := newPipePair()
	defer func() { _ = peerRW.Close() }()

	releaseInbound := make(chan struct{})
	var bothStarted sync.WaitGroup
	bothStarted.Add(2)

	conn := rpc.NewConn(clientRW, rpc.ConnOptions{
		InboundWorkers: 4,
		OnRequest: func(_ context.Context, req rpc.IncomingRequest) (any, *rpc.RPCError) {
			bothStarted.Done()
			<-releaseInbound
			return map[string]any{"kind": req.ID.Kind, "id": req.ID.String()}, nil
		},
	})
	defer func() { _ = conn.Close() }()

	peerResCh := make(chan string, 4)
	go func() {
		sc := bufio.NewScanner(peerRW)
		for sc.Scan() {
			line := sc.Text()
			var env struct {
				Method string `json:"method"`
			}
			_ = json.Unmarshal([]byte(line), &env)
			if env.Method == "" {
				peerResCh <- line
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	callErrCh := make(chan error, 1)
	go func() {
		var out map[string]any
		callErrCh <- conn.Call(ctx, "turn/start", map[string]any{"p": 1}, &out)
	}()

	_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","id":1,"method":"approve/int"}`+"\n")
	_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","id":"1","method":"approve/str"}`+"\n")
	bothStarted.Wait()
	close(releaseInbound)

	for range 2 {
		select {
		case <-peerResCh:
		case <-ctx.Done():
			t.Fatal("timed out waiting for inbound responses for id 1 and \"1\"")
		}
	}
	_, _ = io.WriteString(peerRW, `{"jsonrpc":"2.0","id":1,"result":{"ok":true}}`+"\n")
	if err := <-callErrCh; err != nil {
		t.Fatalf("client Call id:1 failed: %v", err)
	}
}
