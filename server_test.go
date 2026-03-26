package highloadserver

import (
	"bytes"
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/sonic"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"
)

func newTestServer(tb testing.TB) *Server {
	tb.Helper()
	cfg := DefaultConfig()
	cfg.ActionWorkers = 2
	cfg.MaxActionWorkers = 4
	cfg.ActionQueueSize = 128
	cfg.PoolShards = 2
	cfg.MaxInFlight = 64
	cfg.RequestTimeout = 2 * time.Second
	return New(cfg)
}

func newTestClient(tb testing.TB, srv *Server) (*fasthttp.Client, *fasthttputil.InmemoryListener) {
	tb.Helper()
	ln := fasthttputil.NewInmemoryListener()
	go func() {
		_ = srv.Serve(ln)
	}()
	client := &fasthttp.Client{
		Dial: func(_ string) (net.Conn, error) {
			return ln.Dial()
		},
	}
	return client, ln
}

func TestHealthz(t *testing.T) {
	srv := newTestServer(t)
	defer srv.Close()
	client, ln := newTestClient(t, srv)
	defer ln.Close()

	var req fasthttp.Request
	var resp fasthttp.Response
	req.SetRequestURI("http://test.local/healthz")
	req.Header.SetMethod(fasthttp.MethodGet)
	if err := client.Do(&req, &resp); err != nil {
		t.Fatalf("healthz request failed: %v", err)
	}

	if resp.StatusCode() != fasthttp.StatusOK {
		t.Fatalf("unexpected status: %d", resp.StatusCode())
	}
	if !strings.Contains(string(resp.Body()), `"status":"ok"`) {
		t.Fatalf("unexpected body: %s", string(resp.Body()))
	}
}

func TestWorkRoundTrip(t *testing.T) {
	srv := newTestServer(t)
	defer srv.Close()
	client, ln := newTestClient(t, srv)
	defer ln.Close()

	var req fasthttp.Request
	var resp fasthttp.Response
	req.SetRequestURI("http://test.local/v1/work")
	req.Header.SetMethod(fasthttp.MethodPost)
	req.Header.SetContentType("application/json")
	req.SetBody(bytes.NewBufferString(`{"payload":"arcomago","rounds":8}`).Bytes())
	if err := client.Do(&req, &resp); err != nil {
		t.Fatalf("work request failed: %v", err)
	}

	if resp.StatusCode() != fasthttp.StatusOK {
		t.Fatalf("unexpected status: %d body=%s", resp.StatusCode(), string(resp.Body()))
	}

	var out WorkResponse
	if err := sonic.ConfigFastest.Unmarshal(resp.Body(), &out); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(out.Digest) != 64 {
		t.Fatalf("unexpected digest length: %d", len(out.Digest))
	}
	if out.Rounds != 8 {
		t.Fatalf("unexpected rounds: %d", out.Rounds)
	}
}

func TestWorkBurst(t *testing.T) {
	srv := newTestServer(t)
	defer srv.Close()
	client, ln := newTestClient(t, srv)
	defer ln.Close()

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var req fasthttp.Request
			var resp fasthttp.Response
			req.SetRequestURI("http://test.local/v1/work")
			req.Header.SetMethod(fasthttp.MethodPost)
			req.Header.SetContentType("application/json")
			req.SetBody(bytes.NewBufferString(`{"payload":"burst","rounds":64}`).Bytes())
			if err := client.Do(&req, &resp); err != nil {
				errCh <- err
				return
			}
			if resp.StatusCode() != fasthttp.StatusOK {
				errCh <- &unexpectedStatusError{status: resp.StatusCode(), body: string(resp.Body())}
			}
		}()
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			t.Fatalf("burst request failed: %v", err)
		}
	}
}

func TestComputeDigestCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	digest, err := computeDigest(ctx, "arcomago", 128)
	if err == nil {
		t.Fatal("expected cancellation error")
	}
	if digest != "" {
		t.Fatalf("expected empty digest, got %q", digest)
	}
}

type unexpectedStatusError struct {
	status int
	body   string
}

func (e *unexpectedStatusError) Error() string {
	return fasthttp.StatusMessage(e.status) + ": " + e.body
}
