package highloadserver

import (
	"runtime"
	"time"
)

type Config struct {
	HTTPAddr          string
	RequestTimeout    time.Duration
	ActionWorkers     int
	MaxActionWorkers  int
	ActionQueueSize   int
	PoolShards        int
	MaxInFlight       int
	PoolScaleInterval time.Duration
	MaxPayloadBytes   int64
}

func DefaultConfig() Config {
	cpuCount := runtime.NumCPU()
	if cpuCount < 1 {
		cpuCount = 1
	}
	return Config{
		HTTPAddr:          ":8088",
		RequestTimeout:    2 * time.Second,
		ActionWorkers:     cpuCount,
		MaxActionWorkers:  cpuCount * 2,
		ActionQueueSize:   8192,
		PoolShards:        cpuCount,
		MaxInFlight:       8192,
		PoolScaleInterval: 500 * time.Millisecond,
		MaxPayloadBytes:   1 << 20,
	}
}
