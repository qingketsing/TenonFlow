package enterprise

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"

	"example.com/inference-orchestrator/contract"
)

// MountTarget 指定一个消费端。PVC 和 Pod 属于同一命名空间，路径位于指定容器内。
type MountTarget struct {
	ClusterRef    string `json:"clusterRef"`
	NodeName      string `json:"nodeName"`
	Namespace     string `json:"namespace"`
	PodName       string `json:"podName"`
	ContainerName string `json:"containerName"`
	PVCName       string `json:"pvcName"`
	MountPath     string `json:"mountPath"`
}

type MountRequest struct {
	Filesystem       string      `json:"filesystem"`
	StorageClassName string      `json:"storageClassName"`
	Target           MountTarget `json:"target"`
}

func (r MountRequest) validate() error {
	target := r.Target
	for _, field := range []string{r.Filesystem, r.StorageClassName, target.ClusterRef,
		target.NodeName, target.Namespace, target.PodName, target.ContainerName, target.PVCName} {
		if strings.TrimSpace(field) == "" {
			return errors.New("需要 filesystem、storageClassName 及完整的消费端 target")
		}
	}
	if !path.IsAbs(target.MountPath) || path.Clean(target.MountPath) != target.MountPath {
		return errors.New("mountPath 需要规范的容器内绝对路径")
	}
	return nil
}

// MountEvidence 由接入方根据实际挂载填写。PodUID 标识完成检查的 Pod 实例。
type MountEvidence struct {
	Observed MountRequest `json:"observed"`
	PodUID   string       `json:"podUID"`
	Readable bool         `json:"readable"`
}

func mountHandler(m Mounter) contract.Handler {
	return func(ctx context.Context, raw json.RawMessage) (json.RawMessage, error) {
		var req MountRequest
		if !json.Valid(raw) {
			return nil, errors.New("挂载任务需要一个 JSON 对象")
		}
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&req); err != nil {
			return nil, fmt.Errorf("解析挂载声明: %w", err)
		}
		if err := req.validate(); err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		result, err := m.EnsureMounted(ctx, req)
		if err != nil {
			return nil, err
		}
		if result.Observed != req || strings.TrimSpace(result.PodUID) == "" || !result.Readable {
			return nil, errors.New("需要与声明一致的实际挂载、消费 Pod UID 和可读结果")
		}
		return json.Marshal(result)
	}
}
