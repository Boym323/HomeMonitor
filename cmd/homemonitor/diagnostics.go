package main

import (
	"runtime"
	runtimemetrics "runtime/metrics"
	"sync"
	"time"

	"syscall"
)

type systemSnapshot struct {
	Version        string   `json:"version"`
	CPUPercent     *float64 `json:"cpu_percent,omitempty"`
	HeapAllocBytes uint64   `json:"heap_alloc_bytes"`
	HeapSysBytes   uint64   `json:"heap_sys_bytes"`
	Goroutines     int      `json:"goroutines"`
	DiskFreeBytes  *uint64  `json:"data_directory_free_bytes,omitempty"`
	DiskTotalBytes *uint64  `json:"data_directory_total_bytes,omitempty"`
}

type cpuSample struct {
	mu        sync.Mutex
	at        time.Time
	seconds   float64
	available bool
}

var processCPU cpuSample

func systemDiagnostics(dataDir string) systemSnapshot {
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	snapshot := systemSnapshot{
		Version: "0.1.0", HeapAllocBytes: memory.HeapAlloc,
		HeapSysBytes: memory.HeapSys, Goroutines: runtime.NumGoroutine(),
	}
	var samples = []runtimemetrics.Sample{{Name: "/cpu/classes/total:cpu-seconds"}}
	runtimemetrics.Read(samples)
	if samples[0].Value.Kind() == runtimemetrics.KindFloat64 {
		current, now := samples[0].Value.Float64(), time.Now()
		processCPU.mu.Lock()
		if processCPU.available && current >= processCPU.seconds && now.After(processCPU.at) {
			percent := (current - processCPU.seconds) / now.Sub(processCPU.at).Seconds() * 100
			snapshot.CPUPercent = &percent
		}
		processCPU.at, processCPU.seconds, processCPU.available = now, current, true
		processCPU.mu.Unlock()
	}
	if dataDir != "" {
		var filesystem syscall.Statfs_t
		if err := syscall.Statfs(dataDir, &filesystem); err == nil {
			free := uint64(filesystem.Bavail) * uint64(filesystem.Bsize)
			total := uint64(filesystem.Blocks) * uint64(filesystem.Bsize)
			snapshot.DiskFreeBytes, snapshot.DiskTotalBytes = &free, &total
		}
	}
	return snapshot
}
