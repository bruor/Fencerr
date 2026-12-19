package proxy

import (
	"io"
	"log"
	"os"
	"strings"
	"sync"
)

// LogRingBuffer captures the most recent log entries in a fixed-capacity circular buffer.
type LogRingBuffer struct {
	mu    sync.RWMutex
	lines []string
	head  int
	count int
	max   int
}

// GlobalLogBuffer holds up to 1000 recent log messages.
var GlobalLogBuffer = NewLogRingBuffer(1000)

func NewLogRingBuffer(max int) *LogRingBuffer {
	if max <= 0 {
		max = 1000
	}
	return &LogRingBuffer{
		lines: make([]string, max),
		max:   max,
	}
}

func (b *LogRingBuffer) Write(p []byte) (n int, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	str := strings.TrimRight(string(p), "\r\n")
	if b.count < b.max {
		idx := (b.head + b.count) % b.max
		b.lines[idx] = str
		b.count++
	} else {
		b.lines[b.head] = str
		b.head = (b.head + 1) % b.max
	}
	return len(p), nil
}

// GetLogs returns a snapshot of all buffered log lines in chronological order.
func (b *LogRingBuffer) GetLogs() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	res := make([]string, b.count)
	for i := 0; i < b.count; i++ {
		res[i] = b.lines[(b.head+i)%b.max]
	}
	return res
}

// InitGlobalLogger configures standard logger to write simultaneously to stdout and the memory ring buffer.
func InitGlobalLogger() {
	multi := io.MultiWriter(os.Stdout, GlobalLogBuffer)
	log.SetOutput(multi)
}
