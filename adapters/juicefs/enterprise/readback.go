package enterprise

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"strings"
)

// ReadScope pins a read to a published version and a concrete consumer Pod incarnation.
type ReadScope struct {
	Data     PublishedData `json:"data"`
	Mount    MountRequest  `json:"mount"`
	PodUID   string        `json:"podUID"`
	Mode     string        `json:"mode"` // published or warm
	CacheRef string        `json:"cacheRef,omitempty"`
}

func (s ReadScope) validate() error {
	if err := s.Data.validate(); err != nil {
		return err
	}
	if err := s.Mount.validate(); err != nil {
		return err
	}
	if strings.TrimSpace(s.PodUID) == "" {
		return errors.New("读回需要消费 Pod 的 UID")
	}
	switch s.Mode {
	case "published":
		if s.CacheRef != "" {
			return errors.New("要求缓存命中时请使用 warm 模式")
		}
	case "warm":
		if strings.TrimSpace(s.CacheRef) == "" {
			return errors.New("热读需要目标 cacheRef")
		}
	default:
		return errors.New("读回模式应为 published 或 warm")
	}
	return nil
}

type CacheRead struct {
	CacheRef    string `json:"cacheRef"`
	ServedBytes int64  `json:"servedBytes"` // Logical bytes served by this cache for this read.
	OriginBytes *int64 `json:"originBytes"` // nil means origin traffic was not measured.
}

type ReadMeasurement struct {
	BytesRead     int64      `json:"bytesRead"`
	ElapsedMicros int64      `json:"elapsedMicros"`
	Cache         *CacheRead `json:"cache,omitempty"`
}

func (m ReadMeasurement) verify(s ReadScope) error {
	if m.BytesRead <= 0 || m.ElapsedMicros <= 0 {
		return errors.New("需要业务容器实际读到的字节数和耗时")
	}
	if s.Mode == "warm" {
		c := m.Cache
		switch {
		case c == nil || c.OriginBytes == nil:
			return errors.New("内容校验通过，缺少本次读取的缓存或回源观测")
		case c.CacheRef != s.CacheRef:
			return fmt.Errorf("内容校验通过，观测的缓存 %q 与要求的 %q 不符", c.CacheRef, s.CacheRef)
		case *c.OriginBytes != 0:
			return fmt.Errorf("内容校验通过，要求零回源，观测到 %d 字节", *c.OriginBytes)
		case c.ServedBytes != m.BytesRead:
			return fmt.Errorf("内容校验通过，缓存提供 %d 字节，本次共读 %d 字节", c.ServedBytes, m.BytesRead)
		}
	}
	return nil
}

type SmallFilesRequest struct {
	Scope         ReadScope `json:"scope"`
	Directory     string    `json:"directory"` // Relative to the published manifest root.
	ExpectedFiles int64     `json:"expectedFiles"`
	ExpectedLinks int64     `json:"expectedLinks"`
}

func (r SmallFilesRequest) validate() error {
	if !fs.ValidPath(r.Directory) || r.ExpectedFiles < 1 || r.ExpectedLinks < 0 {
		return errors.New("小文件验收需要清单内目录、正数文件数和非负链接数")
	}
	return r.Scope.validate()
}

type SmallFilesEvidence struct {
	Observed          SmallFilesRequest `json:"observed"`
	VerifiedFiles     int64             `json:"verifiedFiles"` // Distinct manifest paths verified by content.
	VerifiedLinks     int64             `json:"verifiedLinks"` // Distinct links checked against the manifest.
	OpenReadP95Micros int64             `json:"openReadP95Micros"`
	Read              ReadMeasurement   `json:"read"`
	FilesPerSecond    float64           `json:"filesPerSecond"` // Computed from verified regular files.
}

func (e *SmallFilesEvidence) verify(r SmallFilesRequest) error {
	if e.Observed != r || e.VerifiedFiles != r.ExpectedFiles || e.VerifiedLinks != r.ExpectedLinks || e.OpenReadP95Micros <= 0 {
		return errors.New("小文件的消费端、清单、逐项校验数量或 P95 观测不符")
	}
	if err := e.Read.verify(r.Scope); err != nil {
		return err
	}
	e.FilesPerSecond = float64(e.VerifiedFiles) * 1e6 / float64(e.Read.ElapsedMicros)
	return nil
}

type LargeFileRequest struct {
	Scope     ReadScope `json:"scope"`
	Path      string    `json:"path"`
	SizeBytes int64     `json:"sizeBytes"`
	SHA256    string    `json:"sha256"`
}

func (r LargeFileRequest) validate() error {
	if !fs.ValidPath(r.Path) || r.Path == "." || r.SizeBytes < 1 || len(r.SHA256) != 2*sha256.Size {
		return errors.New("大文件验收需要清单内文件路径、正数字节数和完整 SHA-256")
	}
	if _, err := hex.DecodeString(r.SHA256); err != nil {
		return errors.New("无效的 SHA-256")
	}
	return r.Scope.validate()
}

type LargeFileEvidence struct {
	Observed        LargeFileRequest `json:"observed"`
	ReadSHA256      string           `json:"readSHA256"` // Digest computed over the actual byte stream.
	FirstByteMicros int64            `json:"firstByteMicros"`
	Read            ReadMeasurement  `json:"read"`
	MiBPerSecond    float64          `json:"miBPerSecond"` // Computed from the full read.
}

func (e *LargeFileEvidence) verify(r LargeFileRequest) error {
	if e.Observed != r || e.Read.BytesRead != r.SizeBytes || !strings.EqualFold(e.ReadSHA256, r.SHA256) {
		return errors.New("大文件的消费端、版本、读取长度或 SHA-256 不符")
	}
	if e.FirstByteMicros <= 0 || e.FirstByteMicros > e.Read.ElapsedMicros {
		return errors.New("大文件首字节耗时不在读取窗口内")
	}
	if err := e.Read.verify(r.Scope); err != nil {
		return err
	}
	e.MiBPerSecond = mibPerSecond(e.Read.BytesRead, e.Read.ElapsedMicros)
	return nil
}
