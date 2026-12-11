// Package taskjson adapts typed requests and evidence to the DAG's JSON handler.
package taskjson

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	"example.com/inference-orchestrator/contract"
)

func Handler[I, O any](run func(context.Context, I) (O, error)) contract.Handler {
	return func(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !json.Valid(input) {
			return nil, errors.New("任务输入需要有效 JSON")
		}
		decoder := json.NewDecoder(bytes.NewReader(input))
		decoder.DisallowUnknownFields()
		var req I
		if err := decoder.Decode(&req); err != nil {
			return nil, err
		}
		result, err := run(ctx, req)
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return json.Marshal(result)
	}
}
