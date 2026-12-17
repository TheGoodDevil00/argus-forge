//go:build !linux

package main

import "runtime"

func readProcStats() (rssBytes uint64, openFDs int, maxFDs uint64) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.Sys, 0, 0
}
