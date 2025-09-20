// Go Developer
// Задание для команды разработки решений для управления корпоративной защитой
// Даллакян Гаянэ Самвеловна
package worker_pool

import (
	"sync"
)

// task — обёртка над функцией, которую надо выполнить.
// done нужен только для SubmitWait, чтобы дождаться завершения.
type task struct {
	fn   func()
	done chan struct{}
}

type WorkerPool struct {
	tasks     chan task
	wg        sync.WaitGroup
	workersWg sync.WaitGroup
}

// NewWorkerPool создаёт пул с заданным количеством воркеров.
// Очередь фиксированного размера (100), чтобы не создавать задачи бесконтрольно.
func NewWorkerPool(numberOfWorkers int) *WorkerPool {
	wp := &WorkerPool{
		// Еслы воркеры заняты, Submit блокируется.
		tasks: make(chan task, 100),
	}
	wp.workersWg.Add(numberOfWorkers)
	// Запускаем горутины-воркеры
	for i := 0; i < numberOfWorkers; i++ {
		go wp.worker()
	}
	return wp
}

// worker — обычная горутина.
// Берёт задачу из канала, выполняет, если есть done — сигнализирует.
func (wp *WorkerPool) worker() {
	defer wp.workersWg.Done() // Под конец уменьшаем счетчик активных воркеров
	for t := range wp.tasks {
		t.fn()
		if t.done != nil {
			close(t.done)
		}
		wp.wg.Done()
	}
}

// Submit - добавить таску в воркер пул
func (wp *WorkerPool) Submit(fn func()) {
	wp.wg.Add(1)
	// Отправляем задачу в очередь
	wp.tasks <- task{fn: fn}
}

// SubmitWait - добавить таску в воркер пул и дождаться окончания ее выполнения
func (wp *WorkerPool) SubmitWait(fn func()) {
	wp.wg.Add(1)
	done := make(chan struct{}) // Канал для ожидания завершенияя.
	wp.tasks <- task{
		fn:   fn,
		done: done,
	}
	<-done
}

// Stop - остановить воркер пул, дождаться выполнения только тех тасок, которые выполняются сейчас
func (wp *WorkerPool) Stop() {
	// Не принимаем новые задачи
	close(wp.tasks)
	wp.workersWg.Wait()
}

// StopWait - остановить воркер пул, дождаться выполнения всех тасок, даже тех, что не начали выполняться, но лежат в очереди
func (wp *WorkerPool) StopWait() {
	wp.wg.Wait()        // Ждём выполнения всех задач
	close(wp.tasks)     // Закрываем очередь
	wp.workersWg.Wait() // Ждём завершения воркеров
}
