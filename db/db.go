package db

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type TaskStatus string

const (
	TaskStatusQUEUED    TaskStatus = "QUEUED"
	TaskStatusRUNNING   TaskStatus = "RUNNING"
	TaskStatusCOMPLETED TaskStatus = "COMPLETED"
	TaskStatusFAILED    TaskStatus = "FAILED"
)

type Task struct {
	ID          int64      `json:"id"`
	InsertedAt  time.Time  `json:"inserted_at"`
	Queue       string     `json:"queue"`
	TaskName    string     `json:"task_name"`
	DisplayName string     `json:"display_name"`
	Input       []byte     `json:"input"`
	Output      []byte     `json:"output"`
	Status      TaskStatus `json:"status"`
}

const initQuery = `
DO $$
BEGIN
    CREATE TYPE task_status AS ENUM ('QUEUED', 'RUNNING', 'COMPLETED', 'FAILED');
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

CREATE TABLE IF NOT EXISTS tasks (
    id BIGINT GENERATED ALWAYS AS IDENTITY,
    inserted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    queue TEXT NOT NULL,
    task_name TEXT NOT NULL,
    display_name TEXT NOT NULL,
    input JSONB NOT NULL,
    output JSONB,
    status task_status NOT NULL DEFAULT 'QUEUED',
    CONSTRAINT v1_task_pkey PRIMARY KEY (id)
);

CREATE INDEX IF NOT EXISTS tasks_query_idx ON tasks (queue, status, id);
`

func InitDB(ctx context.Context) (*pgxpool.Pool, error) {
	fmt.Println("Creating db ...")

	dbUrl := os.Getenv("DATABASE_URL")
	if dbUrl == "" {
		panic("DATABASE_URL environment variable is not set")
	}
	conf, err := pgxpool.ParseConfig(dbUrl)

	pool, err := pgxpool.NewWithConfig(context.Background(), conf)

	if err != nil {
		panic(err)
	}

	_, err = pool.Exec(ctx, initQuery)
	if err != nil {
		return nil, err
	}

	return pool, nil
}

const insertQuery = `INSERT into tasks (
		queue,
    task_name,
    display_name,
    input
) VALUES ($1, $2, $3, $4)
RETURNING id, inserted_at, queue, task_name, display_name, input, output, status`

func InsertTask(ctx context.Context, pool *pgxpool.Pool, queue string, taskName string, displayName string, input []byte) (*Task, error) {
	row := pool.QueryRow(ctx, insertQuery, queue, taskName, displayName, input)
	var i Task
	err := row.Scan(
		&i.ID,
		&i.InsertedAt,
		&i.Queue,
		&i.TaskName,
		&i.DisplayName,
		&i.Input,
		&i.Output,
		&i.Status,
	)
	return &i, err
}

const getTasks = `
WITH tasks_to_dequeue AS (
    SELECT
        id, inserted_at, queue, task_name, display_name, input, output, status
    FROM
        tasks t
    WHERE
        t.queue = $1
        AND t.status = 'QUEUED'
    ORDER BY t.id ASC
    LIMIT 
        COALESCE($2::integer, 100)
    FOR UPDATE SKIP LOCKED
)
UPDATE
    tasks t
SET
    status = 'RUNNING'
FROM
    tasks_to_dequeue td
WHERE
    t.id = td.id
RETURNING t.id, t.inserted_at, t.queue, t.task_name, t.display_name, t.input, t.output, t.status
`

func GetTasksToWork(ctx context.Context, pool *pgxpool.Pool, queue string, limit int) ([]*Task, error) {
	rows, err := pool.Query(ctx, getTasks, queue, limit)
	if err != nil {
		return nil, err
	}

	defer rows.Close()

	var items []*Task
	for rows.Next() {
		var i Task
		if err := rows.Scan(
			&i.ID,
			&i.InsertedAt,
			&i.Queue,
			&i.TaskName,
			&i.DisplayName,
			&i.Input,
			&i.Output,
			&i.Status,
		); err != nil {
			return nil, err
		}
		items = append(items, &i)
	}

	return items, nil
}

const finaliseTaskQuery = `
UPDATE
    tasks
SET
    status = $2,
    output = $3
WHERE
    id = $1
    AND status = 'RUNNING'
RETURNING id, inserted_at, queue, task_name, display_name, input, output, status
`

func FinaliseTask(ctx context.Context, pool *pgxpool.Pool, id int, status TaskStatus, output []byte) (*Task, error) {
	row := pool.QueryRow(ctx, finaliseTaskQuery, id, status, output)

	var i Task
	err := row.Scan(
		&i.ID,
		&i.InsertedAt,
		&i.Queue,
		&i.TaskName,
		&i.DisplayName,
		&i.Input,
		&i.Output,
		&i.Status,
	)
	return &i, err
}
