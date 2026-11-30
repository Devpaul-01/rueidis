package rueidis

import (
	"context"
	"errors"
	"math/rand"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/rueidis/internal/cmds"
)

//gocyclo:ignore
func TestRing(t *testing.T) {
	defer ShouldNotLeak(SetupLeakDetection())
	t.Run("PutOne", func(t *testing.T) {
		ring := newRing(DefaultRingScale)
		size := 5000
		fixture := make(map[string]struct{}, size)
		for i := range size {
			fixture[strconv.Itoa(i)] = struct{}{}
		}

		for cmd := range fixture {
			go ring.PutOne(context.Background(), cmds.NewCompleted([]string{cmd}))
		}

		for len(fixture) != 0 {
			cmd1, _, _ := ring.NextWriteCmd()
			if cmd1.IsEmpty() {
				runtime.Gosched()
				continue
			}
			cmd2, _, ch, _ := ring.NextResultCh()
			ring.FinishResult()
			if cmd1.Commands()[0] != cmd2.Commands()[0] {
				t.Fatalf("cmds read by NextWriteCmd and NextResultCh is not the same one")
			}
			if ch == nil || len(ch) != 0 {
				t.Fatalf("channel from NextResultCh is broken")
			}
			delete(fixture, cmd1.Commands()[0])
		}
	})

	t.Run("PutMulti", func(t *testing.T) {
		ring := newRing(DefaultRingScale)
		size := 5000
		fixture := make(map[string]struct{}, size)
		for i := range size {
			fixture[strconv.Itoa(i)] = struct{}{}
		}

		base := [][]string{{"a"}, {"b"}, {"c"}, {"d"}}
		for cmd := range fixture {
			go ring.PutMulti(context.Background(), cmds.NewMultiCompleted(append([][]string{{cmd}}, base...)), nil)
		}

		for len(fixture) != 0 {
			_, cmd1, _ := ring.NextWriteCmd()
			if cmd1 == nil {
				runtime.Gosched()
				continue
			}
			_, cmd2, ch, _ := ring.NextResultCh()
			ring.FinishResult()
			for j := range cmd1 {
				if cmd1[j].Commands()[0] != cmd2[j].Commands()[0] {
					t.Fatalf("cmds read by NextWriteCmd and NextResultCh is not the same one")
				}
			}
			if ch == nil || len(ch) != 0 {
				t.Fatalf("channel from NextResultCh is broken")
			}
			delete(fixture, cmd1[0].Commands()[0])
		}
	})

	t.Run("NextWriteCmd & NextResultCh", func(t *testing.T) {
		ring := newRing(DefaultRingScale)
		if one, multi, _ := ring.NextWriteCmd(); !one.IsEmpty() || multi != nil {
			t.Fatalf("NextWriteCmd should returns nil if empty")
		}
		if one, multi, ch, _ := ring.NextResultCh(); !one.IsEmpty() || multi != nil || ch != nil {
			t.Fatalf("NextResultCh should returns nil if not NextWriteCmd yet")
		} else {
			ring.FinishResult()
		}

		ring.PutOne(context.Background(), cmds.NewCompleted([]string{"0"}))
		if one, _, _ := ring.NextWriteCmd(); len(one.Commands()) == 0 || one.Commands()[0] != "0" {
			t.Fatalf("NextWriteCmd should returns next cmd")
		}
		if one, _, ch, _ := ring.NextResultCh(); len(one.Commands()) == 0 || one.Commands()[0] != "0" || ch == nil {
			t.Fatalf("NextResultCh should returns next cmd after NextWriteCmd")
		} else {
			ring.FinishResult()
		}

		ring.PutMulti(context.Background(), cmds.NewMultiCompleted([][]string{{"0"}}), nil)
		if _, multi, _ := ring.NextWriteCmd(); len(multi) == 0 || multi[0].Commands()[0] != "0" {
			t.Fatalf("NextWriteCmd should returns next cmd")
		}
		if _, multi, ch, _ := ring.NextResultCh(); len(multi) == 0 || multi[0].Commands()[0] != "0" || ch == nil {
			t.Fatalf("NextResultCh should returns next cmd after NextWriteCmd")
		} else {
			ring.FinishResult()
		}
	})

	t.Run("PutOne Wakeup WaitForWrite", func(t *testing.T) {
		ring := newRing(DefaultRingScale)
		if one, _, ch := ring.NextWriteCmd(); ch == nil {
			go func() {
				time.Sleep(time.Millisecond * 100)
				ring.PutOne(context.Background(), cmds.PingCmd)
			}()
			if one, _, ch = ring.WaitForWrite(); ch != nil && one.Commands()[0] == cmds.PingCmd.Commands()[0] {
				return
			}
		}
		t.Fatal("Should sleep")
	})

	t.Run("PutMulti Wakeup WaitForWrite", func(t *testing.T) {
		ring := newRing(DefaultRingScale)
		if _, _, ch := ring.NextWriteCmd(); ch == nil {
			go func() {
				time.Sleep(time.Millisecond * 100)
				ring.PutMulti(context.Background(), []Completed{cmds.PingCmd}, nil)
			}()
			if _, multi, ch := ring.WaitForWrite(); ch != nil && multi[0].Commands()[0] == cmds.PingCmd.Commands()[0] {
				return
			}
		}
		t.Fatal("Should sleep")
	})
}

func TestRingInflightAccounting(t *testing.T) {
	defer ShouldNotLeak(SetupLeakDetection())

	ring := newRing(1) // 2 slots
	if ring.size != 2 {
		t.Fatalf("unexpected ring size %d", ring.size)
	}
	for round := range 5 {
		for i := range int(ring.size) {
			if _, err := ring.PutOne(context.Background(), cmds.NewCompleted([]string{strconv.Itoa(round*10 + i)})); err != nil {
				t.Fatal(err)
			}
		}
		if got := ring.inflight(); got != int32(ring.size) {
			t.Fatalf("round %d: inflight should be %d once the ring is full, got %d", round, ring.size, got)
		}
		for i := range int(ring.size) {
			if cmd, _, _ := ring.NextWriteCmd(); cmd.IsEmpty() {
				t.Fatalf("round %d: expected a command to write", round)
			}
			if _, _, ch, _ := ring.NextResultCh(); ch == nil {
				t.Fatalf("round %d: expected a result channel", round)
			}
			ring.FinishResult()
			if got, want := ring.inflight(), int32(ring.size)-int32(i)-1; got != want {
				t.Fatalf("round %d: inflight should be %d after recycling a slot, got %d", round, want, got)
			}
		}
	}
	if got := ring.waiters.Load(); got != 0 {
		t.Fatalf("waiters should be 0, got %d", got)
	}
}

func fillRing(t *testing.T, ring *ring) {
	t.Helper()
	for i := range int(ring.size) {
		if _, err := ring.PutOne(context.Background(), cmds.NewCompleted([]string{"fill", strconv.Itoa(i)})); err != nil {
			t.Fatal(err)
		}
	}
}

// recycleOne simulates the pipe consuming one slot: write it, then take its result channel.
// It returns the first command word of what was written.
func recycleOne(t *testing.T, ring *ring) string {
	t.Helper()
	one, multi, _ := ring.NextWriteCmd()
	var name string
	switch {
	case !one.IsEmpty():
		name = one.Commands()[0]
	case len(multi) != 0:
		name = multi[0].Commands()[0]
	default:
		t.Fatal("expected a command to write")
	}
	if _, _, ch, _ := ring.NextResultCh(); ch == nil {
		t.Fatal("expected a result channel")
	}
	ring.FinishResult()
	return name
}

func waitPut(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(3 * time.Second):
		t.Fatal("Put did not return in time")
		return nil
	}
}

func TestRingContextWhenFull(t *testing.T) {
	defer ShouldNotLeak(SetupLeakDetection())

	puts := map[string]func(ctx context.Context, ring *ring, name string) error{
		"PutOne": func(ctx context.Context, ring *ring, name string) error {
			_, err := ring.PutOne(ctx, cmds.NewCompleted([]string{name}))
			return err
		},
		"PutMulti": func(ctx context.Context, ring *ring, name string) error {
			_, err := ring.PutMulti(ctx, cmds.NewMultiCompleted([][]string{{name}, {"b"}}), nil)
			return err
		},
	}

	for name, put := range puts {
		t.Run(name+" returns when the context is done", func(t *testing.T) {
			ring := newRing(1)
			fillRing(t, ring)

			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- put(ctx, ring, "late") }()

			if err := waitPut(t, done); err != context.DeadlineExceeded {
				t.Fatalf("expected context.DeadlineExceeded, got %v", err)
			}
			if got := ring.waiters.Load(); got != 0 {
				t.Fatalf("waiters should be 0, got %d", got)
			}
			// drain so the leak detector sees a clean state
			for range int(ring.size) {
				recycleOne(t, ring)
			}
		})

		t.Run(name+" returns when the context is canceled", func(t *testing.T) {
			ring := newRing(1)
			fillRing(t, ring)

			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- put(ctx, ring, "late") }()
			time.Sleep(20 * time.Millisecond)
			cancel()

			if err := waitPut(t, done); err != context.Canceled {
				t.Fatalf("expected context.Canceled, got %v", err)
			}
			for range int(ring.size) {
				recycleOne(t, ring)
			}
		})

		t.Run(name+" abandoned by its context leaves no hole in the ring", func(t *testing.T) {
			ring := newRing(1)
			fillRing(t, ring)

			for range 10 { // several abandoned admissions while full
				ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
				done := make(chan error, 1)
				go func() { done <- put(ctx, ring, "abandoned") }()
				if err := waitPut(t, done); err == nil {
					t.Fatal("expected an error from a full ring")
				}
				cancel()
			}

			for range int(ring.size) { // consume the filled slots
				if got := recycleOne(t, ring); got != "fill" {
					t.Fatalf("unexpected command %v, abandoned puts must never be enqueued", got)
				}
			}

			// the ring must still deliver, in order, what is put after the abandoned attempts
			for i := range 3 * int(ring.size) {
				done := make(chan error, 1)
				go func() { done <- put(context.Background(), ring, "after"+strconv.Itoa(i)) }()
				if err := waitPut(t, done); err != nil {
					t.Fatal(err)
				}
				if got := recycleOne(t, ring); got != "after"+strconv.Itoa(i) {
					t.Fatalf("expected after%d, got %v", i, got)
				}
			}
			if got := ring.inflight(); got != 0 {
				t.Fatalf("inflight should be 0, got %d", got)
			}
		})

		t.Run(name+" blocked with a live context is admitted once a slot is recycled", func(t *testing.T) {
			ring := newRing(1)
			fillRing(t, ring)

			done := make(chan error, 1)
			go func() { done <- put(context.Background(), ring, "waiting") }()
			select {
			case err := <-done:
				t.Fatalf("Put should block while the ring is full, got %v", err)
			case <-time.After(30 * time.Millisecond):
			}

			recycleOne(t, ring)
			if err := waitPut(t, done); err != nil {
				t.Fatal(err)
			}
			for range int(ring.size) { // the remaining fill, then "waiting"
				recycleOne(t, ring)
			}
		})
	}
}

// TestRingContextStress hammers a tiny ring with producers whose contexts expire at random while a slow
// consumer keeps the ring full. Every command whose Put succeeded must be delivered exactly once and in
// a consistent state, and nothing that was rejected may show up.
func TestRingContextStress(t *testing.T) {
	defer ShouldNotLeak(SetupLeakDetection())

	const producers, perProducer = 32, 200
	ring := newRing(2) // 4 slots

	var (
		mu       sync.Mutex
		accepted = make(map[string]int)
		rejected int
		wg       sync.WaitGroup
		done     atomic.Bool
	)
	for p := range producers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(p)))
			for i := range perProducer {
				name := strconv.Itoa(p) + "-" + strconv.Itoa(i)
				ctx, cancel := context.WithTimeout(context.Background(), time.Duration(rng.Intn(300))*time.Microsecond)
				var err error
				if i%2 == 0 {
					_, err = ring.PutOne(ctx, cmds.NewCompleted([]string{name}))
				} else {
					_, err = ring.PutMulti(ctx, cmds.NewMultiCompleted([][]string{{name}, {"b"}}), nil)
				}
				cancel()
				mu.Lock()
				if err == nil {
					accepted[name]++
				} else if errors.Is(err, context.DeadlineExceeded) {
					rejected++
				} else {
					t.Errorf("unexpected error %v", err)
				}
				mu.Unlock()
			}
		}()
	}
	go func() { wg.Wait(); done.Store(true) }()

	delivered := make(map[string]int)
	for n := 0; ; {
		one, multi, _ := ring.NextWriteCmd()
		var name string
		switch {
		case !one.IsEmpty():
			name = one.Commands()[0]
		case len(multi) != 0:
			name = multi[0].Commands()[0]
		default:
			if done.Load() && ring.inflight() == 0 {
				goto finished
			}
			runtime.Gosched()
			continue
		}
		if _, _, ch, _ := ring.NextResultCh(); ch == nil {
			t.Fatal("expected a result channel")
		}
		ring.FinishResult()
		delivered[name]++
		if n++; n%4 == 0 {
			time.Sleep(50 * time.Microsecond) // slow consumer: keep the ring full
		}
	}
finished:
	mu.Lock()
	defer mu.Unlock()
	if len(accepted) == 0 || rejected == 0 {
		t.Fatalf("the test is vacuous: accepted=%d rejected=%d", len(accepted), rejected)
	}
	if len(delivered) != len(accepted) {
		t.Fatalf("delivered %d commands but %d were accepted", len(delivered), len(accepted))
	}
	for name, c := range delivered {
		if c != 1 || accepted[name] != 1 {
			t.Fatalf("command %s: delivered %d times, accepted %d times", name, c, accepted[name])
		}
	}
	if got := ring.inflight(); got != 0 {
		t.Fatalf("inflight should be 0, got %d", got)
	}
	if got := ring.waiters.Load(); got != 0 {
		t.Fatalf("waiters should be 0, got %d", got)
	}
	t.Logf("accepted=%d rejected=%d", len(accepted), rejected)
}

func BenchmarkRingPut(b *testing.B) {
	ring := newRing(DefaultRingScale)
	cmd := cmds.NewCompleted([]string{"GET", "k"})
	stop := make(chan struct{})
	finished := make(chan struct{})
	go func() { // a stand-in for the pipe's writer and reader goroutines
		defer close(finished)
		for {
			one, multi, _ := ring.NextWriteCmd()
			if one.IsEmpty() && len(multi) == 0 {
				select {
				case <-stop:
					return
				default:
					runtime.Gosched()
					continue
				}
			}
			ring.NextResultCh()
			ring.FinishResult()
		}
	}()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			ring.PutOne(ctx, cmd)
		}
	})
	b.StopTimer()
	for ring.inflight() != 0 {
		runtime.Gosched()
	}
	close(stop)
	<-finished
}

// BenchmarkRingPutNotFull measures the common case: the ring never fills up.
func BenchmarkRingPutNotFull(b *testing.B) {
	ring := newRing(DefaultRingScale)
	cmd := cmds.NewCompleted([]string{"GET", "k"})
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ring.PutOne(ctx, cmd)
		ring.NextWriteCmd()
		ring.NextResultCh()
		ring.FinishResult()
	}
}

// inflight returns the number of positions claimed but not yet recycled.
func (r *ring) inflight() int32 {
	return int32(atomic.LoadUint32(&r.write) - atomic.LoadUint32(&r.released))
}
