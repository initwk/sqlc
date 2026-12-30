package analyzer

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sqlc-dev/sqlc/internal/config"
	"github.com/sqlc-dev/sqlc/internal/dbmanager"
)

const testURI = "postgres://user:pass@127.0.0.1:1/sqlc?sslmode=disable"

type fakeDBManager struct {
	calls atomic.Int32
	delay time.Duration
	uri   string
}

func (f *fakeDBManager) CreateDatabase(context.Context, *dbmanager.CreateDatabaseRequest) (*dbmanager.CreateDatabaseResponse, error) {
	f.calls.Add(1)
	time.Sleep(f.delay)
	return &dbmanager.CreateDatabaseResponse{Uri: f.uri}, nil
}

func (f *fakeDBManager) Close(context.Context) {}

// getPool is called from concurrent Analyze calls. A fresh analyzer must
// create only one pool, and for managed databases only one database.
func TestGetPoolConcurrentManagedDatabase(t *testing.T) {
	client := &fakeDBManager{delay: 50 * time.Millisecond, uri: testURI}
	a := New(client, config.Database{Managed: true})
	defer a.Close(context.Background())

	const n = 8
	start := make(chan struct{})
	pools := make([]*pgxpool.Pool, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			pools[i], errs[i] = a.getPool(context.Background(), []string{"CREATE TABLE t (id int);"})
		}(i)
	}
	close(start)
	wg.Wait()

	for i := range n {
		if errs[i] != nil {
			t.Fatalf("goroutine %d: unexpected error: %v", i, errs[i])
		}
		if pools[i] != pools[0] {
			t.Errorf("goroutine %d: got a different pool than goroutine 0", i)
		}
	}
	if got := client.calls.Load(); got != 1 {
		t.Errorf("CreateDatabase called %d times, want 1", got)
	}
}

func TestGetPoolConcurrentURI(t *testing.T) {
	a := New(nil, config.Database{URI: testURI})
	defer a.Close(context.Background())

	const n = 8
	start := make(chan struct{})
	pools := make([]*pgxpool.Pool, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			pools[i], errs[i] = a.getPool(context.Background(), nil)
		}(i)
	}
	close(start)
	wg.Wait()

	for i := range n {
		if errs[i] != nil {
			t.Fatalf("goroutine %d: unexpected error: %v", i, errs[i])
		}
		if pools[i] != pools[0] {
			t.Errorf("goroutine %d: got a different pool than goroutine 0", i)
		}
	}
}

func TestCloseClosesPool(t *testing.T) {
	a := New(nil, config.Database{URI: testURI})
	pool, err := a.getPool(context.Background(), nil)
	if err != nil {
		t.Fatalf("getPool: %v", err)
	}
	if err := a.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := pool.Acquire(context.Background()); err == nil {
		t.Error("expected Acquire on a closed pool to fail")
	}
}
