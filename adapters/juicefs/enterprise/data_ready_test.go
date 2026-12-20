package enterprise_test

import (
	"context"
	"encoding/json"
	"os"
	"slices"
	"testing"

	task "example.com/inference-orchestrator"
	ee "example.com/inference-orchestrator/adapters/juicefs/enterprise"
)

func dataGraph(t *testing.T) task.Graph {
	t.Helper()
	raw, err := os.ReadFile("data-ready.graph.json")
	if err != nil {
		t.Fatal(err)
	}
	var g task.Graph
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatal(err)
	}
	return g
}

// These callbacks supply synthetic receipts. No files, sockets or platform jobs are opened.
func dataExecutor(t *testing.T, fault string) *task.Executor {
	t.Helper()
	var registry task.Registry
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(ee.RegisterMount(&registry, mounterFunc(func(_ context.Context, r ee.MountRequest) (ee.MountEvidence, error) {
		return ee.MountEvidence{Observed: r, PodUID: "demo-consumer-uid", Readable: true}, nil
	})))
	check(ee.RegisterConnectivity(&registry, func(_ context.Context, r ee.ConnectivityRequest) (ee.ConnectivityEvidence, error) {
		e := ee.ConnectivityEvidence{Observed: r.Route, SourceReadOK: true, DestinationReadOK: true, DestinationWriteOK: r.DestinationAccess == "write-read"}
		if fault == "wrong runner" {
			e.Observed.RunnerRef = "other-worker"
		}
		return e, nil
	}))
	check(ee.RegisterBandwidth(&registry, func(_ context.Context, r ee.BandwidthRequest) (ee.BandwidthEvidence, error) {
		return ee.BandwidthEvidence{Observed: r.Route, Method: r.Method, TransferredBytes: r.ProbeBytes,
			ElapsedMicros: 2_000_000, Concurrency: 1, MiBPerSecond: 9999}, nil
	}))
	check(ee.RegisterGroupsCopy(&registry, func(_ context.Context, r ee.GroupsCopyRequest) (ee.GroupsCopyEvidence, error) {
		e := ee.GroupsCopyEvidence{SourceRef: r.SourceRef, Published: r.Data, Stage: "published", JobID: "copy-1", ManifestVerified: true}
		switch fault {
		case "staged":
			e.Stage = "staged"
		case "old manifest":
			e.Published.ManifestRef = "old"
		}
		return e, nil
	}))
	check(ee.RegisterWarmup(&registry, func(_ context.Context, r ee.WarmupRequest) (ee.WarmupEvidence, error) {
		e := ee.WarmupEvidence{Observed: r, CoveredBytes: r.RequiredBytes}
		if fault == "partly cached" {
			e.CoveredBytes--
		}
		return e, nil
	}))
	measurement := func(scope ee.ReadScope, bytes int64) ee.ReadMeasurement {
		m := ee.ReadMeasurement{BytesRead: bytes, ElapsedMicros: 1_000_000}
		if scope.Mode == "warm" {
			zero := int64(0)
			m.Cache = &ee.CacheRead{CacheRef: scope.CacheRef, ServedBytes: bytes, OriginBytes: &zero}
		}
		return m
	}
	check(ee.RegisterSmallFiles(&registry, func(_ context.Context, r ee.SmallFilesRequest) (ee.SmallFilesEvidence, error) {
		e := ee.SmallFilesEvidence{Observed: r, VerifiedFiles: r.ExpectedFiles, VerifiedLinks: r.ExpectedLinks,
			Read: measurement(r.Scope, r.ExpectedFiles*4096), OpenReadP95Micros: 500}
		switch fault {
		case "missing symlink":
			e.VerifiedLinks = 0
		case "replaced pod":
			e.Observed.Scope.PodUID = "new-pod"
		}
		return e, nil
	}))
	check(ee.RegisterLargeFile(&registry, func(_ context.Context, r ee.LargeFileRequest) (ee.LargeFileEvidence, error) {
		e := ee.LargeFileEvidence{Observed: r, ReadSHA256: r.SHA256, FirstByteMicros: 500, Read: measurement(r.Scope, r.SizeBytes)}
		if fault == "wrong checksum" {
			e.ReadSHA256 = "incorrect"
		}
		if r.Scope.Mode == "warm" {
			switch fault {
			case "origin fallback":
				*e.Read.Cache.OriginBytes = r.SizeBytes
				e.Read.Cache.ServedBytes = 0
			case "no attribution":
				e.Read.Cache.OriginBytes = nil
			case "wrong cache":
				e.Read.Cache.CacheRef = "other-cache"
			}
		}
		return e, nil
	}))
	e, err := task.NewExecutor(&registry, 4)
	check(err)
	return e
}

func TestDataReadyGraph(t *testing.T) {
	g := dataGraph(t)
	for _, tc := range []struct {
		fault, failed string
		blocked       []string
	}{
		{"healthy", "", nil},
		{"wrong runner", "connect", []string{"bandwidth", "publish", "small-published", "large-published", "warmup", "small-warm", "large-warm"}},
		{"staged", "publish", []string{"small-published", "large-published", "warmup", "small-warm", "large-warm"}},
		{"old manifest", "publish", []string{"small-published", "large-published", "warmup", "small-warm", "large-warm"}},
		{"missing symlink", "small-published", []string{"warmup", "small-warm", "large-warm"}},
		{"replaced pod", "small-published", []string{"warmup", "small-warm", "large-warm"}},
		{"wrong checksum", "large-published", []string{"warmup", "small-warm", "large-warm"}},
		{"partly cached", "warmup", []string{"small-warm", "large-warm"}},
		{"origin fallback", "large-warm", nil},
		{"no attribution", "large-warm", nil},
		{"wrong cache", "large-warm", nil},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			report, err := dataExecutor(t, tc.fault).Run(context.Background(), g)
			if (err == nil) != (tc.failed == "") || len(report) != 9 {
				t.Fatalf("report size=%d, err=%v", len(report), err)
			}
			for _, n := range g.Nodes {
				want := task.Succeeded
				if n.ID == tc.failed {
					want = task.Failed
				} else if slices.Contains(tc.blocked, n.ID) {
					want = task.Blocked
				}
				if got := report[n.ID]; got.Status != want {
					t.Errorf("%s: got %s (%v), want %s", n.ID, got.Status, got.Err, want)
				}
			}
			if tc.failed == "" {
				var bandwidth ee.BandwidthEvidence
				var small ee.SmallFilesEvidence
				var large ee.LargeFileEvidence
				for id, dest := range map[string]any{"bandwidth": &bandwidth, "small-warm": &small, "large-warm": &large} {
					if err := json.Unmarshal(report[id].Output, dest); err != nil {
						t.Fatal(err)
					}
				}
				if bandwidth.MiBPerSecond != 8 || small.FilesPerSecond != 1024 || large.MiBPerSecond != 64 {
					t.Fatalf("unexpected computed rates: %v, %v, %v", bandwidth.MiBPerSecond, small.FilesPerSecond, large.MiBPerSecond)
				}
			}
		})
	}
}

func TestBandwidthThresholdAndInvalidInput(t *testing.T) {
	var req ee.BandwidthRequest
	for _, n := range dataGraph(t).Nodes {
		if n.Task == ee.BandwidthTask {
			if err := json.Unmarshal(n.Input, &req); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, tc := range []struct {
		name   string
		bytes  int64
		min    float64
		called bool
		want   task.Status
	}{
		{"8 MiB/s accepted", 16 << 20, 8, true, task.Succeeded},
		{"8 MiB/s below policy", 16 << 20, 9, true, task.Failed},
		{"empty probe rejected before call", 0, 0, false, task.Failed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := req
			r.ProbeBytes, r.MinMiBPerSecond = tc.bytes, tc.min
			raw, err := json.Marshal(r)
			if err != nil {
				t.Fatal(err)
			}
			var reg task.Registry
			called := false
			err = ee.RegisterBandwidth(&reg, func(_ context.Context, r ee.BandwidthRequest) (ee.BandwidthEvidence, error) {
				called = true
				return ee.BandwidthEvidence{Observed: r.Route, Method: r.Method, TransferredBytes: r.ProbeBytes, ElapsedMicros: 2_000_000, Concurrency: 1}, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			executor, err := task.NewExecutor(&reg, 1)
			if err != nil {
				t.Fatal(err)
			}
			report, _ := executor.Run(context.Background(), task.Graph{Nodes: []task.Node{{ID: "probe", Task: ee.BandwidthTask, Input: raw}}})
			if report["probe"].Status != tc.want || called != tc.called {
				t.Fatalf("status=%s, called=%v", report["probe"].Status, called)
			}
		})
	}
}
