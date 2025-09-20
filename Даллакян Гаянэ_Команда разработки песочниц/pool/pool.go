// Go Developer.
// Задание для команды разработки песочницы.
// Даллакян Гаянэ Самвеловна.
package pool

import (
	"errors"
	"sync"
)

var (
	// Возвращается, если очередь задач переполнена
	ErrQueueOverflow = errors.New("task queue is full")
)

// Интерфейс пула воркеров
type Pool interface {
	// Добавить задачу в очередь
	Submit(task func()) error
	// Остановить пул и дождаться завершения всех задач
	Stop()
}

// Простая реализация пула
type pool struct {
	tasks chan func()   // очередь задач
	wg    sync.WaitGroup // ждём выполнения всех задач
	hook  func()         // вызывается после каждой задачи (если задан)
}

// Создание пула
func NewPool(workers, queueSize int, hook func()) Pool {
	p := &pool{
		tasks: make(chan func(), queueSize),
		hook:  hook,
	}

	// Поднимаем указанное количество воркеров
	for i := 0; i < workers; i++ {
		go func() {
			for task := range p.tasks {
				task()
				if p.hook != nil {
					p.hook()
				}
				p.wg.Done()
			}
		}()
	}

	return p
}

// Добавление задачи
func (p *pool) Submit(task func()) error {
	select {
	case p.tasks <- task:
		p.wg.Add(1)
		return nil
	default:
		// Очередь переполнена
		return ErrQueueOverflow
	}
}

// Остановка пула
func (p *pool) Stop() {
	// Ждём пока все задачи выполнятся
	p.wg.Wait()
	// Закрываем очередь — воркеры завершатся
	close(p.tasks)
}
