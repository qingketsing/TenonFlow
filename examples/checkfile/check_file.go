// Package checkfile 提供一个本地任务，核对普通文件的字节数。
package checkfile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
)

// Run 接收 path 和 expected_bytes，核对成功后返回 path 和 size_bytes。
func Run(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var request struct {
		Path          string `json:"path"`
		ExpectedBytes *int64 `json:"expected_bytes"`
	}
	if err := json.Unmarshal(input, &request); err != nil {
		return nil, fmt.Errorf("解析文件检查参数: %w", err)
	}
	if request.Path == "" || request.ExpectedBytes == nil || *request.ExpectedBytes < 0 {
		return nil, errors.New("需要提供 path 和非负整数 expected_bytes")
	}
	info, err := os.Stat(request.Path)
	if err != nil {
		return nil, fmt.Errorf("查看 %q: %w", request.Path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%q 不是普通文件", request.Path)
	}
	if info.Size() != *request.ExpectedBytes {
		return nil, fmt.Errorf("%q 预期 %d 字节，实际 %d 字节", request.Path, *request.ExpectedBytes, info.Size())
	}
	return json.Marshal(struct {
		Path      string `json:"path"`
		SizeBytes int64  `json:"size_bytes"`
	}{Path: request.Path, SizeBytes: info.Size()})
}
