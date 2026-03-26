package highloadserver

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrQueueFull = errors.New("worker queue is full")
	ErrClosed    = errors.New("worker pool is closed")
)

type TaskFunc func(context.Context) error

type taskRequest struct {
	ctx    context.Context
	fn     TaskFunc
	result chan error
}

type ringQueue struct {
	mu   sync.Mutex
	buf  []taskRequest
	head int
	size int
}

func newRingQueue(capacity int) ringQueue {
	if capacity < 1 {
		capacity = 1
	}
	return ringQueue{buf: make([]taskRequest, capacity)}
}

func (q *ringQueue) push(req taskRequest) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.size == len(q.buf) {
		return false
	}
	index := (q.head + q.size) % len(q.buf)
	q.buf[index] = req
	q.size++
	return true
}

func (q *ringQueue) pop() (taskRequest, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.size == 0 {
		return taskRequest{}, false
	}

	req := q.buf[q.head]
	q.buf[q.head] = taskRequest{}
	q.head = (q.head + 1) % len(q.buf)
	q.size--
	return req, true
}

type poolShard struct {
	queue ringQueue
}

type Pool struct {
	shards        []poolShard
	metrics       *Metrics
	workSignal    chan struct{}
	closeCh       chan struct{}
	scaleInterval time.Duration
	minWorkers    int
	maxWorkers    int
	queueCapacity int64

	mu             sync.RWMutex
	closed         bool
	wg             sync.WaitGroup
	nextShard      atomic.Uint64
	queueDepth     atomic.Int64
	currentWorkers atomic.Int64
	retireTokens   atomic.Int64
}

func NewPool(minWorkers, maxWorkers, shards, queueSize int, scaleInterval time.Duration, metrics *Metrics) *Pool {
	if minWorkers < 1 {
		minWorkers = 1
	}
	if maxWorkers < minWorkers {
		maxWorkers = minWorkers
	}
	if shards < 1 {
		shards = 1
	}
	if queueSize < shards {
		queueSize = shards
	}
	if scaleInterval <= 0 {
		scaleInterval = 500 * time.Millisecond
	}

	perShard := queueSize / shards
	if queueSize%shards != 0 {
		perShard++
	}

	pool := &Pool{
		shards:        make([]poolShard, shards),
		metrics:       metrics,
		workSignal:    make(chan struct{}, maxWorkers*2),
		closeCh:       make(chan struct{}),
		scaleInterval: scaleInterval,
		minWorkers:    minWorkers,
		maxWorkers:    maxWorkers,
		queueCapacity: int64(perShard * shards),
	}

	for i := range pool.shards {
		pool.shards[i].queue = newRingQueue(perShard)
	}

	pool.metrics.SetPoolConfig(int64(shards), pool.queueCapacity)
	for workerID := 0; workerID < minWorkers; workerID++ {
		pool.spawnWorker(workerID%len(pool.shards), false)
	}

	pool.wg.Add(1)
	go pool.scaler()
	return pool
}

func (p *Pool) Submit(ctx context.Context, fn TaskFunc) error {
	req := taskRequest{
		ctx:    ctx,
		fn:     fn,
		result: make(chan error, 1),
	}

	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return ErrClosed
	}

	start := int(p.nextShard.Add(1)-1) % len(p.shards)
	for offset := 0; offset < len(p.shards); offset++ {
		index := (start + offset) % len(p.shards)
		if p.shards[index].queue.push(req) {
			depth := p.queueDepth.Add(1)
			p.metrics.SetPoolQueueDepth(depth)
			p.signalWork()
			p.mu.RUnlock()
			return p.awaitResult(ctx, req.result)
		}
	}
	p.mu.RUnlock()

	p.metrics.Rejected()
	return ErrQueueFull
}

func (p *Pool) awaitResult(ctx context.Context, result <-chan error) error {
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Pool) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.closeCh)
	p.mu.Unlock()
	p.wg.Wait()
}

func (p *Pool) scaler() {
	defer p.wg.Done()

	ticker := time.NewTicker(p.scaleInterval)
	defer ticker.Stop()

	idleCycles := 0
	for {
		select {
		case <-p.closeCh:
			return
		case <-ticker.C:
			depth := p.queueDepth.Load()
			workers := p.currentWorkers.Load()
			snapshot := p.metrics.Snapshot()

			if (depth > workers || snapshot.AverageWorkLatencyMs > 25) && workers < int64(p.maxWorkers) {
				p.spawnWorker(int(workers)%len(p.shards), true)
				idleCycles = 0
				continue
			}

			if depth == 0 {
				idleCycles++
			} else {
				idleCycles = 0
			}

			if idleCycles >= 4 && workers > int64(p.minWorkers) {
				p.retireTokens.Add(1)
				idleCycles = 0
			}
		}
	}
}

func (p *Pool) spawnWorker(homeShard int, scaled bool) {
	p.currentWorkers.Add(1)
	p.metrics.SetPoolWorkers(p.currentWorkers.Load())
	if scaled {
		p.metrics.PoolScaledUp()
	}
	p.wg.Add(1)
	go p.run(homeShard)
}

func (p *Pool) run(homeShard int) {
	defer p.wg.Done()
	defer func() {
		p.currentWorkers.Add(-1)
		p.metrics.SetPoolWorkers(p.currentWorkers.Load())
	}()

	for {
		if req, ok := p.popFromShard(homeShard); ok {
			p.execute(req)
			continue
		}
		if req, ok := p.steal(homeShard); ok {
			p.metrics.PoolSteal()
			p.execute(req)
			continue
		}
		if p.shouldRetire() {
			p.metrics.PoolScaledDown()
			return
		}

		select {
		case <-p.closeCh:
			return
		case <-p.workSignal:
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func (p *Pool) shouldRetire() bool {
	for {
		tokens := p.retireTokens.Load()
		if tokens <= 0 || p.currentWorkers.Load() <= int64(p.minWorkers) {
			return false
		}
		if p.retireTokens.CompareAndSwap(tokens, tokens-1) {
			return true
		}
	}
}

func (p *Pool) popFromShard(shardIndex int) (taskRequest, bool) {
	req, ok := p.shards[shardIndex].queue.pop()
	if ok {
		depth := p.queueDepth.Add(-1)
		p.metrics.SetPoolQueueDepth(depth)
	}
	return req, ok
}

func (p *Pool) steal(homeShard int) (taskRequest, bool) {
	for offset := 1; offset < len(p.shards); offset++ {
		index := (homeShard + offset) % len(p.shards)
		req, ok := p.shards[index].queue.pop()
		if ok {
			depth := p.queueDepth.Add(-1)
			p.metrics.SetPoolQueueDepth(depth)
			return req, true
		}
	}
	return taskRequest{}, false
}

func (p *Pool) execute(req taskRequest) {
	if err := req.ctx.Err(); err != nil {
		p.metrics.ObserveWork(0, false)
		p.tryRespond(req.result, err)
		return
	}

	startedAt := time.Now()
	err := req.fn(req.ctx)
	p.metrics.ObserveWork(time.Since(startedAt), err == nil)
	p.tryRespond(req.result, err)
}

func (p *Pool) signalWork() {
	select {
	case p.workSignal <- struct{}{}:
	default:
	}
}

func (p *Pool) tryRespond(ch chan error, err error) {
	select {
	case ch <- err:
	default:
	}
}
