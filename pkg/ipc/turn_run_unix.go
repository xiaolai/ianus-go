//go:build unix

package ipc

import (
	"context"
	"fmt"
	"strings"
)

// RunTurn executes turn.run against the connected IPC server.
func (c *Client) RunTurn(ctx context.Context, req RunTurnRequest) (RunTurnResult, error) {
	var out RunTurnResult
	err := c.call(ctx, MethodTurnRun, req, &out)
	return out, err
}

func (s *Server) dispatchTurnRun(ctx context.Context, req Request) Response {
	runner, ok := s.handler.(TurnRunner)
	if !ok {
		return Response{
			ID:    req.ID,
			Error: toRPCError("method_not_found", fmt.Errorf("%w: %s", ErrMethodNotFound, req.Method)),
		}
	}
	var rReq RunTurnRequest
	if err := unmarshalOptionalParams(req.Params, &rReq); err != nil {
		return Response{ID: req.ID, Error: toRPCError("invalid_params", err)}
	}
	if strings.TrimSpace(rReq.Prompt) == "" {
		return Response{
			ID:    req.ID,
			Error: toRPCError("invalid_params", fmt.Errorf("%w: prompt is required", ErrInvalidParams)),
		}
	}
	res, err := runner.RunTurn(ctx, rReq)
	return marshalResult(req.ID, res, err)
}
