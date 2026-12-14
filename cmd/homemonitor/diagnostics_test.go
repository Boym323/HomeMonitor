package main

import (
	"os"
	"testing"
)

func TestSystemDiagnosticsExposeProcessAndDataDirectoryCapacity(t *testing.T) {
	dir := t.TempDir()
	got := systemDiagnostics(dir)
	if got.Version != "0.1.0" || got.HeapAllocBytes == 0 || got.HeapSysBytes == 0 || got.ResidentBytes == nil || *got.ResidentBytes == 0 || got.Goroutines < 1 {
		t.Fatalf("process diagnostics are incomplete: %+v", got)
	}
	if got.DiskFreeBytes == nil || got.DiskTotalBytes == nil || *got.DiskFreeBytes == 0 || *got.DiskTotalBytes < *got.DiskFreeBytes {
		t.Fatalf("data directory diagnostics are incomplete: %+v", got)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatal(err)
	}
}
