//go:build linux

package alerts

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"
)

const benchmarkFreeReserve = uint64(2 * 1024 * 1024 * 1024)
const benchmarkHeadroom = uint64(64 * 1024 * 1024)
const tmpfsMagic = 0x01021994
const ramfsMagic = 0x858458f6

// BenchmarkFileJournalAppend profiles the real append+fsync path on an
// explicitly selected disk-backed directory. Set
// HOMEMONITOR_BENCHMARK_DISK_DIR; the benchmark rejects tmpfs and preserves
// the configured free-space reserve.
func BenchmarkFileJournalAppend(b *testing.B) {
	base := os.Getenv("HOMEMONITOR_BENCHMARK_DISK_DIR")
	if base == "" {
		b.Skip("set HOMEMONITOR_BENCHMARK_DISK_DIR to an existing disk-backed directory")
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(base, &fs); err != nil {
		b.Fatal(err)
	}
	if uint64(fs.Type) == tmpfsMagic || uint64(fs.Type) == ramfsMagic {
		b.Fatalf("benchmark directory must be disk-backed, got filesystem type %#x", fs.Type)
	}
	free := uint64(fs.Bavail) * uint64(fs.Bsize)
	if free < benchmarkFreeReserve+benchmarkHeadroom {
		b.Fatalf("benchmark stopped to preserve 2 GiB free-space reserve (available=%d)", free)
	}
	dir, err := os.MkdirTemp(base, "homemonitor-journal-bench-")
	if err != nil {
		b.Fatal(err)
	}
	defer os.RemoveAll(dir)
	journal, err := NewFileJournal(filepath.Join(dir, "incidents.jsonl"))
	if err != nil {
		b.Fatal(err)
	}
	fdBefore := benchmarkOpenFDs(b)
	writesBefore := benchmarkProcessWriteBytes(b)
	latencies := make([]int64, 0, b.N)
	event := Event{
		Action: "opened",
		At:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		Incident: Incident{
			RuleID: "synthetic", Device: "synthetic-device", Metric: "synthetic_metric",
			Unit: "count", Severity: Warning, State: "open", Value: 42,
		},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i%100 == 0 {
			var current syscall.Statfs_t
			if err := syscall.Statfs(base, &current); err != nil {
				b.Fatal(err)
			}
			if uint64(current.Bavail)*uint64(current.Bsize) < benchmarkFreeReserve {
				b.Fatal("benchmark stopped to preserve 2 GiB free-space reserve")
			}
		}
		event.Incident.ID = fmt.Sprintf("synthetic-%08d", i)
		start := time.Now()
		if err := journal.Append(event); err != nil {
			b.Fatal(err)
		}
		latencies = append(latencies, time.Since(start).Nanoseconds())
	}
	b.StopTimer()
	if len(latencies) == 0 {
		b.Fatal("benchmark produced no append samples")
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	b.ReportMetric(float64(percentileIndex(latencies, 0.50)), "append_p50_ns")
	b.ReportMetric(float64(percentileIndex(latencies, 0.95)), "append_p95_ns")
	if info, err := os.Stat(filepath.Join(dir, "incidents.jsonl")); err == nil {
		b.ReportMetric(float64(info.Size()), "journal_bytes")
	} else {
		b.Fatal(err)
	}
	b.ReportMetric(float64(benchmarkOpenFDs(b)-fdBefore), "fd_delta")
	b.ReportMetric(float64(benchmarkProcessWriteBytes(b)-writesBefore), "process_write_bytes")
	b.Logf("filesystem_type=%#x available_bytes_before=%d", fs.Type, free)
}

func benchmarkOpenFDs(b *testing.B) int {
	b.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		b.Fatal(err)
	}
	return len(entries)
}

func benchmarkProcessWriteBytes(b *testing.B) int64 {
	b.Helper()
	data, err := os.ReadFile("/proc/self/io")
	if err != nil {
		b.Fatal(err)
	}
	for _, line := range strings.Split(string(data), "\n") {
		if value, ok := strings.CutPrefix(line, "write_bytes:"); ok {
			var written int64
			if _, err := fmt.Sscan(value, &written); err != nil {
				b.Fatal(err)
			}
			return written
		}
	}
	b.Fatal("/proc/self/io did not report write_bytes")
	return 0
}

func percentileIndex(values []int64, p float64) int64 {
	index := int(float64(len(values)-1) * p)
	return values[index]
}
