package worker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mohitk05/durable-execution-engine/db"
)

type TaskFunction func(ctx context.Context, input []byte) (output []byte, err error)

type Worker struct {
	pool        *pgxpool.Pool
	functions   sync.Map
	concurrency int
	sem         chan struct{}
}

func NewWorker(pool *pgxpool.Pool, concurrency int) *Worker {
	return &Worker{
		pool:        pool,
		functions:   sync.Map{},
		concurrency: concurrency,
		sem:         make(chan struct{}, concurrency),
	}
}

func (w *Worker) RegisterFunction(name string, fn TaskFunction) {
	w.functions.Store(name, fn)
}

func (w *Worker) Start(ctx context.Context, queue string) error {
	// start a loop which dequeues work from queue, works on it, then goes to the next one

	for {
		select {
		case <-ctx.Done():
			w.drain()
			return ctx.Err()
		default:
			tasks, err := db.GetTasksToWork(ctx, w.pool, queue, w.concurrency-len(w.sem))
			if err != nil {
				return err
			}

			for _, task := range tasks {
				w.doTask(ctx, task)
			}
		}
	}
}

func (w *Worker) drain() {
	for range cap(w.sem) {
		w.sem <- struct{}{}
	}
}

func (w *Worker) doTask(ctx context.Context, t *db.Task) {
	fn, ok := w.functions.Load(t.TaskName)
	if !ok {
		_, err := db.FinaliseTask(ctx, w.pool, int(t.ID), db.TaskStatusFAILED, nil)
		if err != nil {
			log.Println("failed to mark task as failed")
		}
		return
	}

	w.sem <- struct{}{}

	go func() {
		defer func() {
			if r := recover(); r != nil {
				err, ok := r.(error)

				if !ok {
					err = fmt.Errorf("panic: %v", r)
				}

				log.Println("Recovered. Error:\n", err)

				_, err = db.FinaliseTask(ctx, w.pool, int(t.ID), db.TaskStatusFAILED, nil)
				if err != nil && !errors.Is(err, context.Canceled) {
					log.Println("failed to mark task as failed")
				}
			}

			<-w.sem
		}()

		output, err := fn.(TaskFunction)(ctx, t.Input)
		if err != nil {
			_, err2 := db.FinaliseTask(ctx, w.pool, int(t.ID), db.TaskStatusFAILED, output)
			if err2 != nil && !errors.Is(err, context.Canceled) {
				log.Println("failed to mark task as failed")
			}
			return
		}

		_, err = db.FinaliseTask(ctx, w.pool, int(t.ID), db.TaskStatusCOMPLETED, output)
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Println("failed to mark task as failed")
		}

	}()
}
