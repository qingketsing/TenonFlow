package checkfile_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"example.com/inference-orchestrator/contract"
	"example.com/inference-orchestrator/examples/checkfile"
)

func TestFileTask(t *testing.T) {
	var run contract.Handler = checkfile.Run
	path := filepath.Join(t.TempDir(), "model.bin")
	if err := os.WriteFile(path, []byte("abc"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		expected int
		wantOK   bool
	}{
		{"大小相符", 3, true},
		{"大小不符", 4, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input, err := json.Marshal(map[string]any{"path": path, "expected_bytes": tc.expected})
			if err != nil {
				t.Fatal(err)
			}
			output, err := run(context.Background(), input)
			if !tc.wantOK {
				if err == nil || len(output) != 0 {
					t.Fatalf("期望错误和空输出，得到 %s, %v", output, err)
				}
				t.Log(err)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var result struct {
				Path string `json:"path"`
				Size int64  `json:"size_bytes"`
			}
			if err := json.Unmarshal(output, &result); err != nil {
				t.Fatal(err)
			}
			if result.Path != path || result.Size != 3 {
				t.Fatalf("意外输出 %s", output)
			}
			t.Logf("输出 %s", output)
		})
	}
}
