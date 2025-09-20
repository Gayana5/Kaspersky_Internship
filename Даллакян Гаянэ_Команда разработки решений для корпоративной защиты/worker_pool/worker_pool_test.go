package worker_pool

import (
	"sync/atomic"
	"testing"
	"time"
)

func TestSubmit(t *testing.T) {
	wp := NewWorkerPool(3)
	var cnt int32

	// закидываем пачку задач
	for i := 0; i < 10; i++ {
		wp.Submit(func() {
			atomic.AddInt32(&cnt, 1)
		})
	}
	wp.StopWait()

	if cnt != 10 {
		t.Errorf("Submit failed: expected 10, got %d", cnt)
	}
}

func TestSubmitWait(t *testing.T) {
	wp := NewWorkerPool(2)
	var v int32

	// задача должна выполниться синхронно
	wp.SubmitWait(func() {
		atomic.StoreInt32(&v, 42)
	})
	wp.StopWait()

	if v != 42 {
		t.Errorf("SubmitWait failed: expected 42, got %d", v)
	}
}

func TestStop(t *testing.T) {
	wp := NewWorkerPool(1)
	var cnt int32

	// длинные задачи
	for i := 0; i < 5; i++ {
		wp.Submit(func() {
			time.Sleep(50 * time.Millisecond)
			atomic.AddInt32(&cnt, 1)
		})
	}

	wp.Stop()

	// после Stop хотя бы часть задач должна была успеть выполниться
	if cnt == 0 {
		t.Errorf("Stop failed: expected >0, got 0")
	}
}

func TestStopWait(t *testing.T) {
	wp := NewWorkerPool(2)
	var cnt int32

	for i := 0; i < 5; i++ {
		wp.Submit(func() {
			time.Sleep(10 * time.Millisecond)
			atomic.AddInt32(&cnt, 1)
		})
	}

	wp.StopWait()

	if cnt != 5 {
		t.Errorf("StopWait failed: expected 5, got %d", cnt)
	}
}
