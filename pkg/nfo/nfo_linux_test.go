//go:build linux

package nfo

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestWriteActivationEpisodeNFOSkipsChtimesAndCtimeUpdateWhenUnchanged(t *testing.T) {
	tempDir := t.TempDir()
	actNFOPath := filepath.Join(tempDir, "Bad Monkey (2024) - S01E01.nfo")

	updated, err := WriteActivationEpisodeNFO(actNFOPath, "Bad Monkey (2024)")
	if err != nil || !updated {
		t.Fatalf("expected initial NFO write updated=true, got updated=%v err=%v", updated, err)
	}

	infoBefore, err := os.Stat(actNFOPath)
	if err != nil {
		t.Fatalf("stat failed: %v", err)
	}
	statBefore, ok := infoBefore.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("expected *syscall.Stat_t")
	}

	time.Sleep(20 * time.Millisecond)

	updatedSecond, err := WriteActivationEpisodeNFO(actNFOPath, "Bad Monkey (2024)")
	if err != nil || updatedSecond {
		t.Fatalf("expected unchanged NFO updated=false, got updated=%v err=%v", updatedSecond, err)
	}

	infoAfter, err := os.Stat(actNFOPath)
	if err != nil {
		t.Fatalf("stat after failed: %v", err)
	}
	statAfter, ok := infoAfter.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("expected *syscall.Stat_t")
	}

	if statAfter.Ctim != statBefore.Ctim {
		t.Fatalf("expected unchanged NFO ctime to remain identical (no os.Chtimes / IN_ATTRIB); before=%+v after=%+v", statBefore.Ctim, statAfter.Ctim)
	}
}
