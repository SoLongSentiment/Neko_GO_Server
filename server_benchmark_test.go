package highloadserver

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"
)

func BenchmarkServer(b *testing.B) {
	workBody := []byte(`{"payload":"bench","rounds":64}`)

	b.Run("compute_digest", func(b *testing.B) {
		b.ReportAllocs()
		start := time.Now()
		for i := 0; i < b.N; i++ {
			_, _ = computeDigest(context.Background(), "arcomago", 128)
		}
		elapsed := time.Since(start)
		if elapsed > 0 {
			b.ReportMetric(float64(b.N)/elapsed.Seconds(), "digest/s")
		}
	})

	b.Run("http_work_roundtrip", func(b *testing.B) {
		srv := newTestServer(b)
		defer srv.Close()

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

		b.ReportAllocs()
		start := time.Now()
		for i := 0; i < b.N; i++ {
			var req fasthttp.Request
			var resp fasthttp.Response
			req.SetRequestURI("http://bench.local/v1/work")
			req.Header.SetMethod(fasthttp.MethodPost)
			req.Header.SetContentType("application/json")
			req.SetBodyRaw(workBody)
			if err := client.Do(&req, &resp); err != nil {
				b.Fatalf("post work: %v", err)
			}
			if resp.StatusCode() != fasthttp.StatusOK {
				b.Fatalf("unexpected status: %d", resp.StatusCode())
			}
		}
		elapsed := time.Since(start)
		if elapsed > 0 {
			b.ReportMetric(float64(b.N)/elapsed.Seconds(), "roundtrip/s")
		}
	})

	b.Run("http_work_roundtrip_parallel", func(b *testing.B) {
		srv := newTestServer(b)
		defer srv.Close()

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

		b.ReportAllocs()
		start := time.Now()
		b.RunParallel(func(pb *testing.PB) {
			var req fasthttp.Request
			var resp fasthttp.Response
			req.SetRequestURI("http://bench.local/v1/work")
			req.Header.SetMethod(fasthttp.MethodPost)
			req.Header.SetContentType("application/json")
			req.SetBodyRaw(workBody)
			for pb.Next() {
				if err := client.Do(&req, &resp); err != nil {
					b.Fatalf("post work: %v", err)
				}
				if resp.StatusCode() != fasthttp.StatusOK {
					b.Fatalf("unexpected status: %d", resp.StatusCode())
				}
			}
		})
		elapsed := time.Since(start)
		if elapsed > 0 {
			b.ReportMetric(float64(b.N)/elapsed.Seconds(), "roundtrip/s")
		}
	})
}
