package highloadserver

import (
	"context"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bytedance/sonic"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"
)

type BenchScenario struct {
	Name      string        `json:"name"`
	Ops       int64         `json:"ops"`
	Duration  time.Duration `json:"duration"`
	OpsPerSec float64       `json:"ops_per_sec"`
}

type BenchReport struct {
	Module    string          `json:"module"`
	StartedAt time.Time       `json:"started_at"`
	Duration  time.Duration   `json:"duration"`
	Results   []BenchScenario `json:"results"`
}

func RunBenchmarks(duration time.Duration) BenchReport {
	if duration <= 0 {
		duration = time.Second
	}

	cfg := DefaultConfig()
	cfg.ActionWorkers = 2
	cfg.MaxActionWorkers = 4
	cfg.ActionQueueSize = 128
	cfg.PoolShards = 2
	cfg.MaxInFlight = 64
	cfg.RequestTimeout = 2 * time.Second

	srv := New(cfg)
	defer srv.Close()

	report := BenchReport{
		Module:    "highload-server",
		StartedAt: time.Now().UTC(),
		Duration:  duration,
		Results:   make([]BenchScenario, 0, 2),
	}

	startedAt := time.Now()
	var ops int64
	for time.Since(startedAt) < duration {
		_, _ = computeDigest(context.Background(), "arcomago", 128)
		ops++
	}
	report.Results = append(report.Results, BenchScenario{
		Name:      "compute_digest",
		Ops:       ops,
		Duration:  time.Since(startedAt),
		OpsPerSec: float64(ops) / time.Since(startedAt).Seconds(),
	})

	ln := fasthttputil.NewInmemoryListener()
	defer ln.Close()
	go func() {
		_ = srv.Serve(ln)
	}()

	client := &fasthttp.Client{
		Dial: func(_ string) (net.Conn, error) {
			return ln.Dial()
		},
	}

	startedAt = time.Now()
	ops = 0
	workBody := []byte(`{"payload":"bench","rounds":64}`)
	for time.Since(startedAt) < duration {
		var req fasthttp.Request
		var resp fasthttp.Response
		req.SetRequestURI("http://bench.local/v1/work")
		req.Header.SetMethod(fasthttp.MethodPost)
		req.Header.SetContentType("application/json")
		req.SetBodyRaw(workBody)
		if err := client.Do(&req, &resp); err != nil {
			break
		}
		if resp.StatusCode() != fasthttp.StatusOK {
			break
		}
		var out WorkResponse
		if err := sonic.ConfigFastest.Unmarshal(resp.Body(), &out); err != nil {
			break
		}
		ops++
	}
	report.Results = append(report.Results, BenchScenario{
		Name:      "http_work_roundtrip",
		Ops:       ops,
		Duration:  time.Since(startedAt),
		OpsPerSec: float64(ops) / time.Since(startedAt).Seconds(),
	})

	startedAt = time.Now()
	stopCh := make(chan struct{})
	time.AfterFunc(duration, func() {
		close(stopCh)
	})
	var parallelOps atomic.Int64
	var wg sync.WaitGroup
	for worker := 0; worker < cfg.MaxActionWorkers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var req fasthttp.Request
			var resp fasthttp.Response
			req.SetRequestURI("http://bench.local/v1/work")
			req.Header.SetMethod(fasthttp.MethodPost)
			req.Header.SetContentType("application/json")
			req.SetBodyRaw(workBody)
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				if err := client.Do(&req, &resp); err != nil {
					return
				}
				if resp.StatusCode() != fasthttp.StatusOK {
					return
				}
				parallelOps.Add(1)
			}
		}()
	}
	wg.Wait()
	parallelDuration := time.Since(startedAt)
	report.Results = append(report.Results, BenchScenario{
		Name:      "http_work_roundtrip_parallel",
		Ops:       parallelOps.Load(),
		Duration:  parallelDuration,
		OpsPerSec: float64(parallelOps.Load()) / parallelDuration.Seconds(),
	})

	return report
}
