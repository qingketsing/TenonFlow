package enterprise_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	task "example.com/inference-orchestrator"
	"example.com/inference-orchestrator/adapters/juicefs/enterprise"
)

// 单节点测试用的内存控制台。所有值都是示例值。
type fakeConsole struct {
	volume       enterprise.Volume
	region       string
	regionErr    error
	regionWrites int
	volumeWrites int
}

func (c *fakeConsole) LookupVolume(_ context.Context, name string) (enterprise.Volume, error) {
	if c.volume.Name != name {
		return enterprise.Volume{}, enterprise.ErrNotFound
	}
	return c.volume, nil
}

func (c *fakeConsole) LookupRegion(_ context.Context, ref string) (int64, error) {
	if c.regionErr != nil {
		return 0, c.regionErr
	}
	if c.region != ref {
		return 0, enterprise.ErrNotFound
	}
	return 7, nil
}

func (c *fakeConsole) EnsurePrivateRegion(_ context.Context, ref, profile string) (int64, error) {
	if profile != "demo-profile" {
		return 0, errors.New("unknown profile")
	}
	c.regionWrites++
	c.region = ref
	return 7, nil
}

func (c *fakeConsole) EnsureVolume(_ context.Context, name string, regionID int64, bucket string) (enterprise.Volume, error) {
	if regionID != 7 || c.region == "" {
		return enterprise.Volume{}, errors.New("unknown region")
	}
	c.volumeWrites++
	c.volume = enterprise.Volume{ID: 23, Name: name, RegionRef: c.region, Bucket: bucket}
	return c.volume, nil
}

func TestFilesystemTask(t *testing.T) {
	want := enterprise.Volume{ID: 23, Name: "models", RegionRef: "east", Bucket: "model-data"}
	conflictingVolume := want
	conflictingVolume.RegionRef = "west"
	tests := []struct {
		name         string
		console      fakeConsole
		profile      string
		wantStatus   task.Status
		regionWrites int
		volumeWrites int
	}{
		{"reuse volume", fakeConsole{volume: want}, "", task.Succeeded, 0, 0},
		{"create in existing region", fakeConsole{region: "east"}, "", task.Succeeded, 0, 1},
		{"existing region with profile", fakeConsole{region: "east"}, "demo-profile", task.Succeeded, 0, 1},
		{"create private region and volume", fakeConsole{}, "demo-profile", task.Succeeded, 1, 1},
		{"missing region without profile", fakeConsole{}, "", task.Failed, 0, 0},
		{"region lookup denied", fakeConsole{regionErr: errors.New("forbidden")}, "demo-profile", task.Failed, 0, 0},
		{"same name in another region", fakeConsole{volume: conflictingVolume}, "demo-profile", task.Failed, 0, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var r task.Registry
			if err := enterprise.RegisterFilesystem(&r, &tc.console); err != nil {
				t.Fatal(err)
			}
			executor, err := task.NewExecutor(&r, 1)
			if err != nil {
				t.Fatal(err)
			}
			input, err := json.Marshal(enterprise.FilesystemRequest{
				Name: want.Name, RegionRef: want.RegionRef, Bucket: want.Bucket, PrivateRegionProfileRef: tc.profile,
			})
			if err != nil {
				t.Fatal(err)
			}
			graph := task.Graph{Nodes: []task.Node{{ID: "storage", Task: enterprise.FilesystemTask, Input: input}}}
			// 每张图重跑一次，验证成功后复用，以及失败时不会意外创建。
			for i := 0; i < 2; i++ {
				report, err := executor.Run(context.Background(), graph)
				node := report["storage"]
				if node.Status != tc.wantStatus || (err == nil) != (tc.wantStatus == task.Succeeded) {
					t.Fatalf("status=%s, err=%v", node.Status, err)
				}
				if node.Status == task.Succeeded {
					var got enterprise.Volume
					if err := json.Unmarshal(node.Output, &got); err != nil || got != want {
						t.Fatalf("unexpected output: %s", node.Output)
					}
				}
			}
			if tc.console.regionWrites != tc.regionWrites || tc.console.volumeWrites != tc.volumeWrites {
				t.Fatalf("region writes=%d, volume writes=%d", tc.console.regionWrites, tc.console.volumeWrites)
			}
		})
	}
}
