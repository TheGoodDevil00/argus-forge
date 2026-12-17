//go:build linux

package main

import (
	"os"
	"strconv"
	"strings"
	"syscall"
)

func readProcStats() (rssBytes uint64, openFDs int, maxFDs uint64) {
	if raw, err := os.ReadFile("/proc/self/statm"); err == nil {
		fields := strings.Fields(string(raw))
		if len(fields) >= 2 {
			if pages, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
				rssBytes = pages * uint64(os.Getpagesize())
			}
		}
	}
	if f, err := os.Open("/proc/self/fd"); err == nil {
		if names, err := f.Readdirnames(-1); err == nil {
			openFDs = len(names)
		}
		_ = f.Close()
	}
	var rl syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rl); err == nil {
		maxFDs = rl.Cur
	}
	return rssBytes, openFDs, maxFDs
}
