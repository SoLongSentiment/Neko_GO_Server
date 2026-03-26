package highloadserver

import (
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"time"
)

type Metrics struct {
	startedAt time.Time

	totalRequests          atomic.Int64
	totalErrors            atomic.Int64
	rejectedRequests       atomic.Int64
	inFlight               atomic.Int64
	poolQueueDepth         atomic.Int64
	completedJobs          atomic.Int64
	failedJobs             atomic.Int64
	totalRequestDurationNs atomic.Int64
	totalWorkDurationNs    atomic.Int64
	poolWorkers            atomic.Int64
	poolShards             atomic.Int64
	poolQueueCapacity      atomic.Int64
	poolSteals             atomic.Int64
	poolScaleUps           atomic.Int64
	poolScaleDowns         atomic.Int64
}

type MetricsSnapshot struct {
	StartedAt               time.Time `json:"started_at"`
	UptimeSeconds           int64     `json:"uptime_seconds"`
	TotalRequests           int64     `json:"total_requests"`
	TotalErrors             int64     `json:"total_errors"`
	RejectedRequests        int64     `json:"rejected_requests"`
	InFlight                int64     `json:"in_flight"`
	PoolQueueDepth          int64     `json:"pool_queue_depth"`
	CompletedJobs           int64     `json:"completed_jobs"`
	FailedJobs              int64     `json:"failed_jobs"`
	AverageRequestLatencyMs float64   `json:"avg_request_latency_ms"`
	AverageWorkLatencyMs    float64   `json:"avg_work_latency_ms"`
	PoolWorkers             int64     `json:"pool_workers"`
	PoolShards              int64     `json:"pool_shards"`
	PoolQueueCapacity       int64     `json:"pool_queue_capacity"`
	PoolSteals              int64     `json:"pool_steals"`
	PoolScaleUps            int64     `json:"pool_scale_ups"`
	PoolScaleDowns          int64     `json:"pool_scale_downs"`
	Goroutines              int       `json:"goroutines"`
	HeapAllocBytes          uint64    `json:"heap_alloc_bytes"`
	HeapSysBytes            uint64    `json:"heap_sys_bytes"`
}

func NewMetrics() *Metrics {
	return &Metrics{startedAt: time.Now().UTC()}
}

func (m *Metrics) ObserveRequest(status int, duration time.Duration) {
	m.totalRequests.Add(1)
	m.totalRequestDurationNs.Add(duration.Nanoseconds())
	if status >= 400 {
		m.totalErrors.Add(1)
	}
}

func (m *Metrics) ObserveWork(duration time.Duration, ok bool) {
	m.totalWorkDurationNs.Add(duration.Nanoseconds())
	if ok {
		m.completedJobs.Add(1)
		return
	}
	m.failedJobs.Add(1)
}

func (m *Metrics) IncInFlight() { m.inFlight.Add(1) }
func (m *Metrics) DecInFlight() { m.inFlight.Add(-1) }
func (m *Metrics) Rejected()    { m.rejectedRequests.Add(1) }

func (m *Metrics) SetPoolQueueDepth(depth int64) {
	if depth < 0 {
		depth = 0
	}
	m.poolQueueDepth.Store(depth)
}

func (m *Metrics) SetPoolWorkers(size int64) {
	if size < 0 {
		size = 0
	}
	m.poolWorkers.Store(size)
}

func (m *Metrics) SetPoolConfig(shards, queueCapacity int64) {
	m.poolShards.Store(shards)
	m.poolQueueCapacity.Store(queueCapacity)
}

func (m *Metrics) PoolSteal()      { m.poolSteals.Add(1) }
func (m *Metrics) PoolScaledUp()   { m.poolScaleUps.Add(1) }
func (m *Metrics) PoolScaledDown() { m.poolScaleDowns.Add(1) }
func (m *Metrics) PoolQueueDepth() int64 {
	return m.poolQueueDepth.Load()
}

func (m *Metrics) Snapshot() MetricsSnapshot {
	requests := m.totalRequests.Load()
	avgLatencyMs := 0.0
	if requests > 0 {
		avgLatencyMs = float64(m.totalRequestDurationNs.Load()) / float64(time.Millisecond) / float64(requests)
	}

	completed := m.completedJobs.Load()
	failed := m.failedJobs.Load()
	totalJobs := completed + failed
	avgWorkLatencyMs := 0.0
	if totalJobs > 0 {
		avgWorkLatencyMs = float64(m.totalWorkDurationNs.Load()) / float64(time.Millisecond) / float64(totalJobs)
	}

	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	return MetricsSnapshot{
		StartedAt:               m.startedAt,
		UptimeSeconds:           int64(time.Since(m.startedAt).Seconds()),
		TotalRequests:           requests,
		TotalErrors:             m.totalErrors.Load(),
		RejectedRequests:        m.rejectedRequests.Load(),
		InFlight:                m.inFlight.Load(),
		PoolQueueDepth:          m.poolQueueDepth.Load(),
		CompletedJobs:           completed,
		FailedJobs:              failed,
		AverageRequestLatencyMs: avgLatencyMs,
		AverageWorkLatencyMs:    avgWorkLatencyMs,
		PoolWorkers:             m.poolWorkers.Load(),
		PoolShards:              m.poolShards.Load(),
		PoolQueueCapacity:       m.poolQueueCapacity.Load(),
		PoolSteals:              m.poolSteals.Load(),
		PoolScaleUps:            m.poolScaleUps.Load(),
		PoolScaleDowns:          m.poolScaleDowns.Load(),
		Goroutines:              runtime.NumGoroutine(),
		HeapAllocBytes:          mem.HeapAlloc,
		HeapSysBytes:            mem.HeapSys,
	}
}

func (m *Metrics) Prometheus() string {
	s := m.Snapshot()
	var b strings.Builder

	writeCounter := func(name string, value any) {
		fmt.Fprintf(&b, "# TYPE %s counter\n%s %v\n", name, name, value)
	}
	writeGauge := func(name string, value any) {
		fmt.Fprintf(&b, "# TYPE %s gauge\n%s %v\n", name, name, value)
	}

	writeCounter("highload_http_requests_total", s.TotalRequests)
	writeCounter("highload_http_errors_total", s.TotalErrors)
	writeCounter("highload_rejected_requests_total", s.RejectedRequests)
	writeGauge("highload_http_in_flight", s.InFlight)
	writeGauge("highload_pool_queue_depth", s.PoolQueueDepth)
	writeGauge("highload_pool_queue_capacity", s.PoolQueueCapacity)
	writeGauge("highload_pool_workers", s.PoolWorkers)
	writeGauge("highload_pool_shards", s.PoolShards)
	writeCounter("highload_pool_steals_total", s.PoolSteals)
	writeCounter("highload_pool_scale_ups_total", s.PoolScaleUps)
	writeCounter("highload_pool_scale_downs_total", s.PoolScaleDowns)
	writeCounter("highload_jobs_completed_total", s.CompletedJobs)
	writeCounter("highload_jobs_failed_total", s.FailedJobs)
	writeGauge("highload_avg_request_latency_ms", s.AverageRequestLatencyMs)
	writeGauge("highload_avg_work_latency_ms", s.AverageWorkLatencyMs)
	writeGauge("highload_runtime_goroutines", s.Goroutines)
	writeGauge("highload_heap_alloc_bytes", s.HeapAllocBytes)
	writeGauge("highload_heap_sys_bytes", s.HeapSysBytes)

	return b.String()
}
