package enterprise

import (
	"errors"
	"strings"
)

type WarmupRequest struct {
	Data          PublishedData `json:"data"`
	Filesystem    string        `json:"filesystem"`
	CacheRef      string        `json:"cacheRef"`
	RequiredBytes int64         `json:"requiredBytes"` // Logical bytes covered by the manifest's warmup ranges.
}

func (r WarmupRequest) validate() error {
	if strings.TrimSpace(r.Filesystem) == "" || strings.TrimSpace(r.CacheRef) == "" || r.RequiredBytes < 1 {
		return errors.New("预热需要文件系统、目标缓存和非空清单范围")
	}
	return r.Data.validate()
}

// CoveredBytes is observed in the named cache after warmup, including bytes already resident.
type WarmupEvidence struct {
	Observed     WarmupRequest `json:"observed"`
	CoveredBytes int64         `json:"coveredBytes"`
}

func (e *WarmupEvidence) verify(r WarmupRequest) error {
	if e.Observed != r || e.CoveredBytes != r.RequiredBytes {
		return errors.New("目标缓存没有完整覆盖冻结清单要求的字节范围")
	}
	return nil
}
