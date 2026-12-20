package enterprise

import (
	"errors"
	"fmt"
	"strings"
)

// ProbeRoute identifies the actual execution identity, directed endpoints and bounded probe fixture.
type ProbeRoute struct {
	RunnerRef      string `json:"runnerRef"`
	SourceRef      string `json:"sourceRef"`
	DestinationRef string `json:"destinationRef"`
	ProbeRef       string `json:"probeRef"`
}

func (r ProbeRoute) validate() error {
	if strings.TrimSpace(r.RunnerRef) == "" || strings.TrimSpace(r.SourceRef) == "" ||
		strings.TrimSpace(r.DestinationRef) == "" || strings.TrimSpace(r.ProbeRef) == "" {
		return errors.New("探测需要 runnerRef、sourceRef、destinationRef 和 probeRef")
	}
	return nil
}

type ConnectivityRequest struct {
	Route             ProbeRoute `json:"route"`
	DestinationAccess string     `json:"destinationAccess"` // read or write-read on the dedicated fixture.
}

func (r ConnectivityRequest) validate() error {
	if r.DestinationAccess != "read" && r.DestinationAccess != "write-read" {
		return errors.New("需要声明目标探针权限 read 或 write-read")
	}
	return r.Route.validate()
}

type ConnectivityEvidence struct {
	Observed           ProbeRoute `json:"observed"`
	SourceReadOK       bool       `json:"sourceReadOK"`
	DestinationReadOK  bool       `json:"destinationReadOK"`
	DestinationWriteOK bool       `json:"destinationWriteOK"`
}

func (e *ConnectivityEvidence) verify(r ConnectivityRequest) error {
	if e.Observed != r.Route || !e.SourceReadOK || !e.DestinationReadOK {
		return errors.New("需要实际执行端对源和目标探针的读回证据")
	}
	if e.DestinationWriteOK != (r.DestinationAccess == "write-read") {
		return errors.New("目标探针写操作与声明的访问方式不符")
	}
	return nil
}

type BandwidthRequest struct {
	Route           ProbeRoute `json:"route"`
	Method          string     `json:"method"` // object-transfer or tcp; the probe profile names the endpoints for this method.
	ProbeBytes      int64      `json:"probeBytes"`
	MinMiBPerSecond float64    `json:"minMiBPerSecond,omitempty"`
}

func (r BandwidthRequest) validate() error {
	if err := r.Route.validate(); err != nil {
		return err
	}
	if (r.Method != "object-transfer" && r.Method != "tcp") || r.ProbeBytes <= 0 || r.MinMiBPerSecond < 0 {
		return errors.New("带宽探测需要有效的 method、正数 probeBytes 和非负的吞吐下限")
	}
	return nil
}

type BandwidthEvidence struct {
	Observed         ProbeRoute `json:"observed"`
	Method           string     `json:"method"`
	TransferredBytes int64      `json:"transferredBytes"` // Successfully received payload bytes, counted once.
	ElapsedMicros    int64      `json:"elapsedMicros"`
	Concurrency      int        `json:"concurrency"`
	MiBPerSecond     float64    `json:"miBPerSecond"` // Computed by the task.
}

func (e *BandwidthEvidence) verify(r BandwidthRequest) error {
	if e.Observed != r.Route || e.Method != r.Method || e.TransferredBytes != r.ProbeBytes || e.ElapsedMicros <= 0 || e.Concurrency < 1 {
		return errors.New("带宽观测的路由、方法、实传字节、耗时或并发度不符合声明")
	}
	e.MiBPerSecond = mibPerSecond(e.TransferredBytes, e.ElapsedMicros)
	if e.MiBPerSecond < r.MinMiBPerSecond {
		return fmt.Errorf("实际吞吐 %.2f MiB/s 低于要求 %.2f MiB/s", e.MiBPerSecond, r.MinMiBPerSecond)
	}
	return nil
}

func mibPerSecond(bytes, micros int64) float64 {
	return float64(bytes) / (1 << 20) * 1e6 / float64(micros)
}
