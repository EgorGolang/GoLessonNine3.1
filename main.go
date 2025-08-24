package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

var (
	counter  int
	counters int64
	mu       sync.Mutex
)

func main() {
	ctxWithTimeout, cancelTimeout := context.WithTimeout(context.Background(), 7*time.Second)
	defer cancelTimeout()
	errTimeout := withTimeout(ctxWithTimeout)
	if errTimeout != nil {
		fmt.Println("Ошибка выполнения операции")
	}
	_, cancel := context.WithCancel(context.Background())
	go withCancel(context.Background())
	time.Sleep(4 * time.Second)
	fmt.Println("Закрываем работу!")
	cancel()
	fmt.Println("\nWorkers!!!!!")
	const workers = 10
	jobs := make(chan int, 5)
	results := make(chan int, 50)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go worker(jobs, results, &wg)
	}
	input := []int{1, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21, 23, 25, 27, 29, 31, 33}
	for _, i := range input {
		jobs <- i
	}
	close(jobs)
	go func() {
		wg.Wait()
		close(results)
	}()
	for result := range results {
		fmt.Println(result)
	}

	fmt.Println("sync.Mutex!")
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 1000; j++ {
				mu.Lock()
				counter++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	fmt.Println("Увеличение на 1!", counter)

	fmt.Println("sync.atomic!")
	for i := 1; i <= 1000; i++ {
		wg.Add(1)
		go rost(&wg)
	}
	fmt.Println("Atomic")
	wg.Wait()
	fmt.Println("Счетчик", counters)
}

func withTimeout(ctx context.Context) error {
	timer := time.NewTimer(time.Second * 5)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		fmt.Println("Не успел по таймеру!")
		return ctx.Err()
	case <-timer.C:
		fmt.Println("Успел по таймеру!")
		return nil
	}
}
func withCancel(ctx context.Context) {
	select {
	case <-ctx.Done():
		fmt.Println("Отменили работу!", ctx.Err())
		return
	default:
		fmt.Println("Не отменили работу!")
	}
}

func worker(jobs <-chan int, results chan<- int, wg *sync.WaitGroup) {
	defer wg.Done()
	for j := range jobs {
		results <- j * 2
	}
}

func rost(wg *sync.WaitGroup) {
	defer wg.Done()
	atomic.AddInt64(&counters, 1)
}
