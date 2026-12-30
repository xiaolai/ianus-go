package rpc

import (
	"bytes"
	"encoding/json"
	"fmt"
)

type outboundRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      ID              `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type outboundNotification struct {
	JSONRPC string          `json:"jsonrpc"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type outboundResultResponse struct {
	JSONRPC string `json:"jsonrpc"`
	ID      ID     `json:"id"`
	Result  any    `json:"result"`
}

type outboundErrorResponse struct {
	JSONRPC string    `json:"jsonrpc"`
	ID      ID        `json:"id"`
	Error   *RPCError `json:"error"`
}

type wireEnvelope struct {
	JSONRPC json.RawMessage `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  *string         `json:"method"`
	Params  json.RawMessage `json:"params"`
	Result  json.RawMessage `json:"result"`
	Error   json.RawMessage `json:"error"`
}

type frameKind uint8

const (
	frameResponse     frameKind = 1
	frameRequest      frameKind = 2
	frameNotification frameKind = 3
)

type parsedFrame struct {
	kind   frameKind
	id     ID
	method string
	params json.RawMessage
	result json.RawMessage
	rpcErr *RPCError
}

func marshalParams(params any) (json.RawMessage, error) {
	if params == nil {
		return nil, nil
	}
	return json.Marshal(params)
}

func marshalResponse(id ID, res any, rpcErr *RPCError) []byte {
	if rpcErr != nil {
		if b, err := json.Marshal(outboundErrorResponse{
			JSONRPC: "2.0",
			ID:      id,
			Error:   rpcErr,
		}); err == nil {
			return b
		}
	} else {
		b, err := json.Marshal(outboundResultResponse{
			JSONRPC: "2.0",
			ID:      id,
			Result:  res,
		})
		if err == nil {
			return b
		}
		rpcErr = &RPCError{Code: CodeInternalError, Message: err.Error()}
	}
	fallback, _ := json.Marshal(outboundErrorResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error:   rpcErr,
	})
	return fallback
}

func classifyFrame(raw []byte, mode CodecMode) (parsedFrame, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return parsedFrame{}, fmt.Errorf("%w: frame must be a JSON object", ErrInvalidJSON)
	}

	var env wireEnvelope
	if err := json.Unmarshal(trimmed, &env); err != nil {
		return parsedFrame{}, fmt.Errorf("%w: %v", ErrInvalidJSON, err)
	}

	if err := validateVersion(env.JSONRPC, mode); err != nil {
		return parsedFrame{}, err
	}

	hasIDField := len(env.ID) > 0
	var id ID
	if hasIDField {
		if err := id.UnmarshalJSON(env.ID); err != nil {
			return parsedFrame{}, err
		}
	}

	hasMethod := env.Method != nil
	method := ""
	if hasMethod {
		method = *env.Method
		if method == "" {
			return parsedFrame{}, fmt.Errorf("%w: empty method", ErrInvalidJSON)
		}
	}

	hasResult := len(env.Result) > 0
	hasErrorField := len(env.Error) > 0
	var rpcErr *RPCError
	if hasErrorField {
		errTrim := bytes.TrimSpace(env.Error)
		if len(errTrim) == 0 || errTrim[0] != '{' {
			return parsedFrame{}, fmt.Errorf("%w: error must be a JSON object", ErrInvalidJSON)
		}
		var parsedErr RPCError
		if err := json.Unmarshal(errTrim, &parsedErr); err != nil {
			return parsedFrame{}, fmt.Errorf("%w: invalid error object: %v", ErrInvalidJSON, err)
		}
		rpcErr = &parsedErr
	}

	switch {
	case id.Kind != IDNone && hasMethod && !hasResult && !hasErrorField:
		return parsedFrame{
			kind:   frameRequest,
			id:     id,
			method: method,
			params: env.Params,
		}, nil
	case id.Kind != IDNone && !hasMethod && (hasResult != hasErrorField):
		return parsedFrame{
			kind:   frameResponse,
			id:     id,
			result: env.Result,
			rpcErr: rpcErr,
		}, nil
	case !hasIDField && hasMethod && !hasResult && !hasErrorField:
		return parsedFrame{
			kind:   frameNotification,
			method: method,
			params: env.Params,
		}, nil
	default:
		return parsedFrame{}, fmt.Errorf("%w: unclassifiable JSON-RPC frame", ErrInvalidJSON)
	}
}

func validateVersion(rawVer json.RawMessage, mode CodecMode) error {
	if len(rawVer) == 0 {
		switch mode {
		case StrictJSONRPC2:
			return fmt.Errorf("%w: missing jsonrpc version", ErrInvalidJSON)
		case AllowOmittedVersion:
			return nil
		default:
			return fmt.Errorf("%w: unknown codec mode %d", ErrInvalidJSON, mode)
		}
	}
	var ver string
	if err := json.Unmarshal(rawVer, &ver); err != nil || ver != "2.0" {
		return fmt.Errorf("%w: unsupported jsonrpc version %s", ErrInvalidJSON, string(rawVer))
	}
	return nil
}
