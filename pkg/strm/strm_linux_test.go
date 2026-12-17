//go:build linux

package strm

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestWriteSTRMFileDetailedSkipsChtimesAndCtimeUpdateWhenUnchanged(t *testing.T) {
	tempDir := t.TempDir()
	strmPath := filepath.Join(tempDir, "test.strm")
	content := "http://localhost:8080/play/series/tmdb:130853/1/1"

	status, err := WriteSTRMFileDetailed(strmPath, content)
	if err != nil || status != STRMCreated {
		t.Fatalf("expected STRMCreated, got status=%v err=%v", status, err)
	}

	infoBefore, err := os.Stat(strmPath)
	if err != nil {
		t.Fatalf("stat failed: %v", err)
	}
	statBefore, ok := infoBefore.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("expected *syscall.Stat_t")
	}

	// Ensure clock advances so any os.Chtimes call would change Ctim (IN_ATTRIB).
	time.Sleep(20 * time.Millisecond)

	statusSecond, err := WriteSTRMFileDetailed(strmPath, content)
	if err != nil || statusSecond != STRMPreserved {
		t.Fatalf("expected STRMPreserved, got status=%v err=%v", statusSecond, err)
	}

	infoAfter, err := os.Stat(strmPath)
	if err != nil {
		t.Fatalf("stat after failed: %v", err)
	}
	statAfter, ok := infoAfter.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("expected *syscall.Stat_t")
	}

	if statAfter.Ctim != statBefore.Ctim {
		t.Fatalf("expected unchanged file ctime to remain identical (no os.Chtimes / IN_ATTRIB); before=%+v after=%+v", statBefore.Ctim, statAfter.Ctim)
	}
}
