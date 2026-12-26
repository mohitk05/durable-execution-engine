package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	db "github.com/mohitk05/durable-execution-engine/db"
	"github.com/mohitk05/durable-execution-engine/worker"
)

/*
	1. Task queue - distributed. One queue definition.
	2. May have multiple queue instances for different job types.
	3. Queue uses postgres semantics for ensuring mutual exclusivity (locking)
	4. Main program enqueues, workers dequeue and execute
*/

func main() {
	fmt.Println("Hello, world")

	pool, err := db.InitDB(context.Background())
	if err != nil {
		log.Fatal(err)
	}

	defer pool.Close()

	log.Println("connected to db")

	defer pool.Close()

	w := worker.NewWorker(pool, 5)
	log.Println("created worker")
	w.RegisterFunction("print", printMessageTask)
	log.Println("registered function")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		log.Println("starting worker")
		err := w.Start(ctx, "default")
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				log.Fatal(err)
			}
		}
	}()

	for i := range 10 {
		input, err := json.Marshal(taskInput{Message: fmt.Sprintf("Hello %s!", i)})
		if err != nil {
			log.Fatal(err)
		}

		task, err := db.InsertTask(ctx, pool, "default", "print", "Print message", input)
		if err != nil {
			log.Fatal(err)
		}

		fmt.Println("Enqueued task", task.ID, task.DisplayName)
	}

	time.Sleep(2 * time.Second)
}

type taskInput struct {
	Message string `json:"message"`
}

type taskOutput struct {
	Result string `json:"result"`
}

func printMessageTask(ctx context.Context, input []byte) ([]byte, error) {
	log.Println("processing task", string(input), ctx)
	in := taskInput{}
	_ = json.Unmarshal(input, &in)

	log.Println("Printing message:", in.Message)
	time.Sleep(100 * time.Millisecond)

	return json.Marshal(taskOutput{Result: "done"})
}
