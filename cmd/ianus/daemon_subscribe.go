package main

import (
	"context"
	"fmt"
	"time"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/ipc"
)

func (h *runtimeIPCHandler) Subscribe(ctx context.Context, req ipc.SubscribeRequest) (<-chan ipc.Event, error) {
	maxLevel := activity.LevelL2
	if req.MaxLevel != nil {
		if *req.MaxLevel > uint8(activity.LevelL2) {
			return nil, fmt.Errorf("%w: invalid max_level %d", ipc.ErrInvalidParams, *req.MaxLevel)
		}
		maxLevel = activity.Level(*req.MaxLevel)
	}
	var kinds []activity.Kind
	if len(req.Kinds) > 0 {
		kinds = make([]activity.Kind, len(req.Kinds))
		for i, k := range req.Kinds {
			kinds[i] = activity.Kind(k)
		}
	}
	filter := activity.Filter{
		ServerID:  req.ServerID,
		SessionID: req.SessionID,
		TurnID:    req.TurnID,
		AccountID: req.AccountID,
		MaxLevel:  maxLevel,
		Kinds:     kinds,
	}
	hist, sub, err := h.rt.SubscribeFrom(ctx, req.AfterSeq, filter)
	if err != nil {
		return nil, err
	}

	out := make(chan ipc.Event, ipc.DefaultSubscribeBuffer)
	go func() {
		defer close(out)
		defer sub.Close()

		lastSeq := req.AfterSeq
		emit := func(env activity.Envelope) bool {
			if env.Seq <= lastSeq {
				return true
			}
			lastSeq = env.Seq
			select {
			case <-ctx.Done():
				return false
			case out <- mapActivityEvent(env):
				return true
			}
		}
		poll := func() bool {
			page, pollSub, pErr := h.rt.SubscribeFrom(ctx, lastSeq, filter)
			if pollSub != nil {
				pollSub.Close()
			}
			if pErr != nil {
				return ctx.Err() == nil
			}
			for _, env := range page {
				if !emit(env) {
					return false
				}
			}
			return true
		}

		for _, env := range hist {
			if !emit(env) {
				return
			}
		}

		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case env, ok := <-sub.Events():
				if !ok {
					return
				}
				if env.Seq > lastSeq+1 {
					if !poll() {
						return
					}
				}
				if !emit(env) {
					return
				}
			case <-ticker.C:
				if !poll() {
					return
				}
			}
		}
	}()
	return out, nil
}

func mapActivityEvent(env activity.Envelope) ipc.Event {
	var ts int64
	if !env.TS.IsZero() {
		ts = env.TS.UTC().UnixNano()
	}
	return ipc.Event{
		Seq:       env.Seq,
		TS:        ts,
		ServerID:  env.ServerID,
		SessionID: env.SessionID,
		TurnID:    env.TurnID,
		AccountID: env.AccountID,
		Provider:  env.Provider,
		Dialect:   env.Dialect,
		Level:     uint8(env.Level),
		Kind:      string(env.Kind),
		Payload:   env.Payload,
		Redacted:  env.Redacted,
	}
}
