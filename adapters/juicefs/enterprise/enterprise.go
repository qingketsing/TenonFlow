// Package enterprise 将 JuiceFS 商业版能力接入 TenonFlow 的任务注册表。
package enterprise

import (
	"context"
	"errors"

	"example.com/inference-orchestrator/adapters/internal/taskjson"
	"example.com/inference-orchestrator/contract"
)

const (
	FilesystemTask   = "juicefs.filesystem.ensure"
	MountTask        = "juicefs.enterprise.mount.ensure"
	ConnectivityTask = "juicefs.enterprise.network.connectivity"
	BandwidthTask    = "juicefs.enterprise.network.bandwidth"
	GroupsCopyTask   = "juicefs.enterprise.groups-copy.publish"
	WarmupTask       = "juicefs.enterprise.cache.warmup"
	SmallFilesTask   = "juicefs.enterprise.readback.small-files"
	LargeFileTask    = "juicefs.enterprise.readback.large-file"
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

// Each registration accepts a bound method from the deployment's existing platform.
func RegisterConnectivity(r contract.Registrar, probe func(context.Context, ConnectivityRequest) (ConnectivityEvidence, error)) error {
	return registerChecked(r, ConnectivityTask, probe, (*ConnectivityEvidence).verify)
}

func RegisterBandwidth(r contract.Registrar, measure func(context.Context, BandwidthRequest) (BandwidthEvidence, error)) error {
	return registerChecked(r, BandwidthTask, measure, (*BandwidthEvidence).verify)
}

func RegisterGroupsCopy(r contract.Registrar, publish func(context.Context, GroupsCopyRequest) (GroupsCopyEvidence, error)) error {
	return registerChecked(r, GroupsCopyTask, publish, (*GroupsCopyEvidence).verify)
}

func RegisterWarmup(r contract.Registrar, warm func(context.Context, WarmupRequest) (WarmupEvidence, error)) error {
	return registerChecked(r, WarmupTask, warm, (*WarmupEvidence).verify)
}

func RegisterSmallFiles(r contract.Registrar, read func(context.Context, SmallFilesRequest) (SmallFilesEvidence, error)) error {
	return registerChecked(r, SmallFilesTask, read, (*SmallFilesEvidence).verify)
}

func RegisterLargeFile(r contract.Registrar, read func(context.Context, LargeFileRequest) (LargeFileEvidence, error)) error {
	return registerChecked(r, LargeFileTask, read, (*LargeFileEvidence).verify)
}

func registerChecked[R interface{ validate() error }, E any](r contract.Registrar, kind string,
	run func(context.Context, R) (E, error), verify func(*E, R) error) error {
	if r == nil || run == nil {
		return errors.New("注册数据就绪任务需要 Registrar 和平台执行方法")
	}
	return r.Register(kind, taskjson.Handler(func(ctx context.Context, req R) (E, error) {
		if err := req.validate(); err != nil {
			var zero E
			return zero, err
		}
		result, err := run(ctx, req)
		if err == nil {
			err = verify(&result, req)
		}
		return result, err
	}))
}
