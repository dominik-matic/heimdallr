package clock

import (
	"sync"
	"testing"
	"time"
)

func TestRealClock_NowAdvances(t *testing.T) {
	c := New()
	t1 := c.Now()
	time.Sleep(time.Millisecond)
	t2 := c.Now()
	if !t2.After(t1) {
		t.Errorf("expected real clock to advance, got t1=%v t2=%v", t1, t2)
	}
}

func TestFakeClock_StartsAtConfiguredTime(t *testing.T) {
	start := time.Unix(1700000000, 0)
	fc := NewFakeClock(start)
	if !fc.Now().Equal(start) {
		t.Errorf("Now: want %v, got %v", start, fc.Now())
	}
}

func TestFakeClock_AdvanceMovesForward(t *testing.T) {
	start := time.Unix(0, 0)
	fc := NewFakeClock(start)

	fc.Advance(5 * time.Second)
	if got := fc.Now(); !got.Equal(start.Add(5 * time.Second)) {
		t.Errorf("after Advance(5s): want %v, got %v", start.Add(5*time.Second), got)
	}

	fc.Advance(2 * time.Minute)
	want := start.Add(5*time.Second + 2*time.Minute)
	if got := fc.Now(); !got.Equal(want) {
		t.Errorf("cumulative advance: want %v, got %v", want, got)
	}
}

func TestFakeClock_AdvanceZero(t *testing.T) {
	start := time.Unix(100, 0)
	fc := NewFakeClock(start)
	fc.Advance(0)
	if !fc.Now().Equal(start) {
		t.Errorf("Advance(0) should be a no-op, got %v", fc.Now())
	}
}

func TestFakeClock_AdvanceNegative(t *testing.T) {
	// Negative advance moves backward. The clock interface doesn't forbid it,
	// so we just verify the math is consistent.
	start := time.Unix(100, 0)
	fc := NewFakeClock(start)
	fc.Advance(-30 * time.Second)
	want := start.Add(-30 * time.Second)
	if !fc.Now().Equal(want) {
		t.Errorf("Advance(-30s): want %v, got %v", want, fc.Now())
	}
}

func TestFakeClock_ConcurrentNowAndAdvance(t *testing.T) {
	// Race-detector test: concurrent Now() readers and Advance() writers
	// must be serialized by the internal mutex.
	fc := NewFakeClock(time.Unix(0, 0))

	const readers = 8
	const writers = 4
	const writerIters = 1000

	var readersWG, writersWG sync.WaitGroup
	stop := make(chan struct{})

	for range readers {
		readersWG.Add(1)
		go func() {
			defer readersWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = fc.Now()
				}
			}
		}()
	}

	for range writers {
		writersWG.Add(1)
		go func() {
			defer writersWG.Done()
			for range writerIters {
				fc.Advance(time.Microsecond)
			}
		}()
	}

	writersWG.Wait()
	close(stop)
	readersWG.Wait()

	// Final state: writers*writerIters microseconds have elapsed in total.
	want := time.Unix(0, 0).Add(time.Duration(writers*writerIters) * time.Microsecond)
	if !fc.Now().Equal(want) {
		t.Errorf("final time: want %v, got %v", want, fc.Now())
	}
}
