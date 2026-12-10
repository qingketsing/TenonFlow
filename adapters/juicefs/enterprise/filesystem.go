package enterprise

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"example.com/inference-orchestrator/contract"
)

// ErrNotFound 表示在指定控制台和租户下确认资源不存在。
var ErrNotFound = errors.New("JuiceFS resource not found")

type FilesystemRequest struct {
	Name                    string `json:"name"`
	RegionRef               string `json:"regionRef"`
	Bucket                  string `json:"bucket"`
	PrivateRegionProfileRef string `json:"privateRegionProfileRef,omitempty"`
}

// Volume 只包含控制台回读的标识和配置。RegionRef 和 Bucket 使用接入方约定的规范值。
type Volume struct {
	ID        int64  `json:"volumeId"`
	Name      string `json:"name"`
	RegionRef string `json:"regionRef"`
	Bucket    string `json:"bucket"`
}

func filesystemHandler(c Console) contract.Handler {
	return func(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
		var req FilesystemRequest
		if err := json.Unmarshal(input, &req); err != nil {
			return nil, err
		}
		if strings.TrimSpace(req.Name) == "" || strings.TrimSpace(req.RegionRef) == "" || strings.TrimSpace(req.Bucket) == "" {
			return nil, errors.New("需要 name、regionRef 和 bucket")
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		volume, err := c.LookupVolume(ctx, req.Name)
		if errors.Is(err, ErrNotFound) {
			regionID, regionErr := c.LookupRegion(ctx, req.RegionRef)
			if errors.Is(regionErr, ErrNotFound) && strings.TrimSpace(req.PrivateRegionProfileRef) != "" {
				regionID, regionErr = c.EnsurePrivateRegion(ctx, req.RegionRef, req.PrivateRegionProfileRef)
			}
			if regionErr != nil {
				return nil, fmt.Errorf("准备区域 %q: %w", req.RegionRef, regionErr)
			}
			if regionID <= 0 {
				return nil, errors.New("控制台缺少有效的区域 ID")
			}
			volume, err = c.EnsureVolume(ctx, req.Name, regionID, req.Bucket)
			if err != nil {
				return nil, fmt.Errorf("开通文件系统 %q: %w", req.Name, err)
			}
		} else if err != nil {
			return nil, fmt.Errorf("查询文件系统 %q: %w", req.Name, err)
		}

		if volume.ID <= 0 || volume.Name != req.Name || volume.RegionRef != req.RegionRef || volume.Bucket != req.Bucket {
			return nil, fmt.Errorf("控制台返回的文件系统标识、区域或桶与声明不符: %q", req.Name)
		}
		return json.Marshal(volume)
	}
}
