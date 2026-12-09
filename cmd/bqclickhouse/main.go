package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/viant/bqtail/service/clickhouse"
)

func main() {
	migrate := flag.Bool("migrate", false, "create journal schema and exit")
	runners := flag.Int("workers", 2, "maximum simultaneous inserts per process")
	verifiers := flag.Int("verifiers", 1, "maximum simultaneous verification reads per process")
	flag.Parse()
	if *runners < 1 || *runners > 8 {
		log.Fatal("-workers must be between 1 and 8")
	}
	if *verifiers < 0 || *verifiers > 4 {
		log.Fatal("-verifiers must be between 0 and 4")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	journal, err := clickhouse.OpenJournal(os.Getenv("BQTAIL_CH_JOURNAL_DSN"))
	if err != nil {
		log.Fatal(err)
	}
	defer journal.Close()
	if *migrate {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if err := journal.Migrate(ctx); err != nil {
			log.Fatal(err)
		}
		return
	}
	worker, err := clickhouse.NewWorker(journal, os.Getenv("BQTAIL_CH_USER"), os.Getenv("BQTAIL_CH_PASSWORD"))
	if err != nil {
		log.Fatal(err)
	}
	var wg sync.WaitGroup
	for range *runners {
		wg.Go(func() { worker.Run(ctx) })
	}
	for range *verifiers {
		wg.Go(func() { worker.RunVerification(ctx) })
	}
	wg.Wait()
}
