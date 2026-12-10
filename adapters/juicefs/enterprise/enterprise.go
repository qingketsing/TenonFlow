// Package enterprise 将 JuiceFS 商业版能力接入 TenonFlow 的任务注册表。
package enterprise

import (
	"context"
	"errors"

	"example.com/inference-orchestrator/contract"
)

const (
	FilesystemTask = "juicefs.filesystem.ensure"
	MountTask      = "juicefs.enterprise.mount.ensure"
)

// Console 由接入方绑定到指定控制台和租户，使用内部凭据，返回脱敏错误。
// Lookup 仅在确认不存在时返回 ErrNotFound；区域只有可用于建卷时才返回 ID。
// Ensure 必须能处理并发和请求结果未知的重跑，并回读实际资源；遇到配置冲突应报错。
type Console interface {
	LookupVolume(ctx context.Context, name string) (Volume, error)
	LookupRegion(ctx context.Context, regionRef string) (int64, error)
	EnsurePrivateRegion(ctx context.Context, regionRef, profileRef string) (int64, error)
	EnsureVolume(ctx context.Context, name string, regionID int64, bucket string) (Volume, error)
}

// Mounter 由接入方对接自己的作业平台。实现须支持并发、重复执行和取消。
// 成功时目标容器已经通过指定 PVC 挂载并可读。
type Mounter interface {
	EnsureMounted(context.Context, MountRequest) (MountEvidence, error)
}

// RegisterFilesystem 注册文件系统开通能力。
func RegisterFilesystem(r contract.Registrar, c Console) error {
	if r == nil || c == nil {
		return errors.New("注册文件系统任务需要 Registrar 和 Console")
	}
	return r.Register(FilesystemTask, filesystemHandler(c))
}

// RegisterMount 注册消费端挂载能力。已有文件系统时只需注册这一项。
func RegisterMount(r contract.Registrar, m Mounter) error {
	if r == nil || m == nil {
		return errors.New("注册挂载任务需要 Registrar 和 Mounter")
	}
	return r.Register(MountTask, mountHandler(m))
}
