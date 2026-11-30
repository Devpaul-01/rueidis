package rueidis

import (
	"context"
	"sync"
	"sync/atomic"

	"golang.org/x/sys/cpu"
)

type queue interface {
	PutOne(ctx context.Context, m Completed) (chan RedisResult, error)
	PutMulti(ctx context.Context, m []Completed, resps []RedisResult) (chan RedisResult, error)
	NextWriteCmd() (Completed, []Completed, chan RedisResult)
	WaitForWrite() (Completed, []Completed, chan RedisResult)
	NextResultCh() (Completed, []Completed, chan RedisResult, []RedisResult)
	FinishResult()
}

var _ queue = (*ring)(nil)

func newRing(factor int) *ring {
	if factor <= 0 {
		factor = DefaultRingScale
	}
	r := &ring{store: make([]node, 2<<(factor-1))}
	r.mask = uint32(len(r.store) - 1)
	r.size = uint32(len(r.store))
	r.free = make(chan struct{}, len(r.store))
	for i := range r.store {
		m := &sync.Mutex{}
		r.store[i].c1 = sync.NewCond(m)
		r.store[i].c2 = sync.NewCond(m)
		r.store[i].ch = make(chan RedisResult) // this channel can't be buffered
	}
	return r
}

type ring struct {
	resc  *sync.Cond
	store []node // store's size must be 2^N to work with the mask
	_     cpu.CacheLinePad
	write uint32 // number of positions claimed by producers, only advanced by claim()
	_     cpu.CacheLinePad
	read1 uint32
	read2 uint32
	mask  uint32
	size  uint32 // len(store)
	rel   bool   // whether the slot taken by the last NextResultCh should be released, only touched by the reader
	_     cpu.CacheLinePad

	// A position is claimed only while fewer than size positions are in flight (claimed but not yet recycled).
	// Therefore, the slot of a claimed position is always about to be free, and a producer never has to give
	// up a position it already owns. A producer waiting for room does not own any position, so it can leave
	// at any time, for example, when its context is done.
	released uint32        // number of positions recycled by the reader, only advanced by release()
	free     chan struct{} // wakes up producers waiting for room
	waiters  atomic.Int32  // number of producers that may be sleeping on free
}

type node struct {
	c1    *sync.Cond
	c2    *sync.Cond
	ch    chan RedisResult
	one   Completed
	multi []Completed
	resps []RedisResult
	mark  uint32
	slept bool
}

// tryClaim claims the next position of the store if there is room.
func (r *ring) tryClaim() (*node, bool) {
	for {
		w := atomic.LoadUint32(&r.write)
		if w-atomic.LoadUint32(&r.released) >= r.size {
			return nil, false
		}
		if atomic.CompareAndSwapUint32(&r.write, w, w+1) {
			return &r.store[(w+1)&r.mask], true
		}
	}
}

// claim blocks until the next position of the store is claimed or ctx is done.
func (r *ring) claim(ctx context.Context) (*node, error) {
	if n, ok := r.tryClaim(); ok {
		return n, nil
	}
	r.waiters.Add(1)
	defer r.waiters.Add(-1)
	for {
		// Retry after registering as a waiter so that a release happening
		// between the failed attempt above and the select below is not missed.
		if n, ok := r.tryClaim(); ok {
			return n, nil
		}
		select {
		case <-r.free:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// release marks one more position as recycled and wakes up a waiting producer, if any.
func (r *ring) release() {
	atomic.AddUint32(&r.released, 1)
	if r.waiters.Load() != 0 {
		select {
		case r.free <- struct{}{}:
		default: // free is already full of wake-up tokens
		}
	}
}

// PutOne blocks while the ring is full, and gives up with ctx.Err() if ctx is done before a slot is available.
// Once PutOne returns a channel, the command is enqueued and it is no longer affected by ctx.
func (r *ring) PutOne(ctx context.Context, m Completed) (chan RedisResult, error) {
	n, err := r.claim(ctx)
	if err != nil {
		return nil, err
	}
	n.c1.L.Lock()
	for n.mark != 0 {
		n.c1.Wait()
	}
	n.one = m
	n.mark = 1
	s := n.slept
	n.c1.L.Unlock()
	if s {
		n.c2.Broadcast()
	}
	return n.ch, nil
}

// PutMulti behaves like PutOne.
func (r *ring) PutMulti(ctx context.Context, m []Completed, resps []RedisResult) (chan RedisResult, error) {
	n, err := r.claim(ctx)
	if err != nil {
		return nil, err
	}
	n.c1.L.Lock()
	for n.mark != 0 {
		n.c1.Wait()
	}
	n.multi = m
	n.resps = resps
	n.mark = 1
	s := n.slept
	n.c1.L.Unlock()
	if s {
		n.c2.Broadcast()
	}
	return n.ch, nil
}

// NextWriteCmd should be only called by one dedicated thread
func (r *ring) NextWriteCmd() (one Completed, multi []Completed, ch chan RedisResult) {
	r.read1++
	p := r.read1 & r.mask
	n := &r.store[p]
	n.c1.L.Lock()
	if n.mark == 1 {
		one, multi, ch = n.one, n.multi, n.ch
		n.mark = 2
	} else {
		r.read1--
	}
	n.c1.L.Unlock()
	return
}

// WaitForWrite should be only called by one dedicated thread
func (r *ring) WaitForWrite() (one Completed, multi []Completed, ch chan RedisResult) {
	r.read1++
	p := r.read1 & r.mask
	n := &r.store[p]
	n.c1.L.Lock()
	for n.mark != 1 {
		n.slept = true
		n.c2.Wait() // c1 and c2 share the same mutex
		n.slept = false
	}
	one, multi, ch = n.one, n.multi, n.ch
	n.mark = 2
	n.c1.L.Unlock()
	return
}

// NextResultCh should be only called by one dedicated thread
func (r *ring) NextResultCh() (one Completed, multi []Completed, ch chan RedisResult, resps []RedisResult) {
	r.read2++
	p := r.read2 & r.mask
	n := &r.store[p]
	r.resc = n.c1
	n.c1.L.Lock()
	if n.mark == 2 {
		one, multi, ch, resps = n.one, n.multi, n.ch, n.resps
		n.mark = 0
		n.one = Completed{}
		n.multi = nil
		n.resps = nil
		r.rel = true
	} else {
		r.read2--
	}
	return
}

// FinishResult should be only called by one dedicated thread
func (r *ring) FinishResult() {
	if r.resc != nil {
		r.resc.L.Unlock()
		r.resc.Signal()
		r.resc = nil
		if r.rel {
			r.rel = false
			r.release()
		}
	}
}
