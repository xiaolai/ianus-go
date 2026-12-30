package main

import (
	"context"
	"fmt"
	"time"

	"github.com/xiaolai/ianus-go/pkg/activity"
	"github.com/xiaolai/ianus-go/pkg/ipc"
)

type subscribeFromFn func(ctx context.Context, afterSeq int64, filter activity.Filter) ([]activity.Envelope, *activity.Subscription, error)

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
	go subscribeLoop(ctx, req.AfterSeq, filter, hist, sub, h.rt.SubscribeFrom, 100*time.Millisecond, out)
	return out, nil
}

func subscribeLoop(
	ctx context.Context,
	afterSeq int64,
	filter activity.Filter,
	hist []activity.Envelope,
	sub *activity.Subscription,
	subscribeFrom subscribeFromFn,
	pollInterval time.Duration,
	out chan<- ipc.Event,
) {
	defer close(out)
	defer sub.Close()

	lastSeq := afterSeq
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
	poll := func() (ok, alive bool) {
		page, pollSub, pErr := subscribeFrom(ctx, lastSeq, filter)
		if pollSub != nil {
			pollSub.Close()
		}
		if pErr != nil {
			return false, ctx.Err() == nil
		}
		for _, env := range page {
			if !emit(env) {
				return false, false
			}
		}
		return true, true
	}

	for _, env := range hist {
		if !emit(env) {
			return
		}
	}

	ticker := time.NewTicker(pollInterval)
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
				pOK, alive := poll()
				if !alive {
					return
				}
				if !pOK {
					continue
				}
			}
			if !emit(env) {
				return
			}
		case <-ticker.C:
			if _, alive := poll(); !alive {
				return
			}
		}
	}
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
