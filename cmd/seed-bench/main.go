package main

import (
	"context"
	"flag"
	"fmt"
	"time"

	"github.com/Kaleidoscope-code/payledger/internal/config"
	"github.com/Kaleidoscope-code/payledger/internal/model"
	"github.com/Kaleidoscope-code/payledger/internal/repo"
)

// seed-bench seeds N ledger rows and benchmarks:
// 1. Deep OFFSET pagination
// 2. Row-value tuple cursor pagination: (created_at, id) < (?, ?)
// 3. Expanded predicate cursor pagination: (created_at < ?) OR (created_at = ? AND id < ?)
// On MySQL 8, also runs EXPLAIN ANALYZE for both cursor predicates so optimizer choices are verified empirically.
func main() {
	driver := flag.String("driver", "sqlite", "db driver: mysql | sqlite")
	dsn := flag.String("dsn", "payledger_bench.db", "database DSN")
	rows := flag.Int("rows", 100000, "number of ledger rows to seed")
	flag.Parse()

	db, err := repo.OpenDB(config.DBConfig{Driver: *driver, DSN: *dsn, MaxOpenConns: 20, MaxIdleConns: 5})
	if err != nil {
		panic(err)
	}
	if err := repo.AutoMigrate(db); err != nil {
		panic(err)
	}

	ledgerRepo := repo.NewLedgerRepo(db)
	acct, err := ledgerRepo.CreateAccount(context.Background(), 99999, "CNY", 100000000)
	if err != nil {
		panic(err)
	}

	var existing int64
	db.Model(&model.LedgerEntry{}).Where("account_id = ?", acct.ID).Count(&existing)
	if int(existing) < *rows {
		toInsert := *rows - int(existing)
		fmt.Printf("Seeding %d ledger entries into %s (%s)...\n", toInsert, *driver, *dsn)
		baseTime := time.Now().UTC().Add(-time.Duration(toInsert) * time.Second)
		const batchSize = 2000
		batch := make([]model.LedgerEntry, 0, batchSize)
		for i := 0; i < toInsert; i++ {
			seq := int(existing) + i + 1
			batch = append(batch, model.LedgerEntry{
				AccountID:      acct.ID,
				UserID:         acct.UserID,
				BizOrderNo:     fmt.Sprintf("BENCH-%09d", seq),
				EntryType:      model.EntryTypeCapture,
				DeltaAvailable: -100,
				DeltaFrozen:    0,
				BalanceAfter:   100000000 - int64(seq)*100,
				FrozenAfter:    0,
				Remark:         "seed benchmark row",
				CreatedAt:      baseTime.Add(time.Duration(i) * time.Second),
			})
			if len(batch) == batchSize {
				if err := db.CreateInBatches(batch, batchSize).Error; err != nil {
					panic(err)
				}
				batch = batch[:0]
			}
		}
		if len(batch) > 0 {
			if err := db.CreateInBatches(batch, batchSize).Error; err != nil {
				panic(err)
			}
		}
	}

	deepOffset := *rows - 500
	if deepOffset < 1000 {
		deepOffset = 1000
	}

	// 1. Deep OFFSET
	start := time.Now()
	var offsetRows []model.LedgerEntry
	if err := db.Where("account_id = ?", acct.ID).Order("created_at DESC, id DESC").Offset(deepOffset).Limit(20).Find(&offsetRows).Error; err != nil {
		panic(err)
	}
	offsetElapsed := time.Since(start)
	cursorRow := offsetRows[0]

	// 2. Repo ListEntriesCursor (uses MySQL-verified expanded range predicate on MySQL, tuple seek on SQLite).
	_, _ = ledgerRepo.ListEntriesCursor(context.Background(), acct.UserID, cursorRow.CreatedAt, cursorRow.ID, 20)
	start = time.Now()
	page, err := ledgerRepo.ListEntriesCursor(context.Background(), acct.UserID, cursorRow.CreatedAt, cursorRow.ID, 20)
	if err != nil {
		panic(err)
	}
	repoCursorElapsed := time.Since(start)

	// 3. Raw Row-Value Tuple (created_at, id) < (?, ?) for direct comparison on MySQL 8.
	var tupleRows []model.LedgerEntry
	start = time.Now()
	if err := db.Where("account_id = ? AND (created_at, id) < (?, ?)",
		acct.ID, cursorRow.CreatedAt, cursorRow.ID).
		Order("created_at DESC, id DESC").Limit(20).Find(&tupleRows).Error; err != nil {
		panic(err)
	}
	tupleElapsed := time.Since(start)

	fmt.Printf("\n=== Pagination Benchmark (%s, total=%d rows, depth=%d) ===\n", *driver, *rows, deepOffset)
	fmt.Printf("OFFSET %d LIMIT 20           : %v (rows=%d)\n", deepOffset, offsetElapsed, len(offsetRows))
	fmt.Printf("Raw Tuple (ts,id) < (?,?)    : %v (rows=%d)\n", tupleElapsed, len(tupleRows))
	fmt.Printf("Repo ListEntriesCursor       : %v (rows=%d, has_more=%v)\n", repoCursorElapsed, len(page.Items), page.HasMore)
	if repoCursorElapsed > 0 {
		fmt.Printf("Repo Cursor vs OFFSET Speedup: %.2fx\n", float64(offsetElapsed)/float64(repoCursorElapsed))
	}

	if *driver == "mysql" {
		fmt.Println("\n=== MySQL EXPLAIN ANALYZE (Tuple) ===")
		var out string
		db.Raw("EXPLAIN ANALYZE SELECT * FROM ledger_entries WHERE account_id = ? AND (created_at, id) < (?, ?) ORDER BY created_at DESC, id DESC LIMIT 21",
			acct.ID, cursorRow.CreatedAt, cursorRow.ID).Scan(&out)
		fmt.Println(out)

		fmt.Println("\n=== MySQL EXPLAIN ANALYZE (Expanded OR) ===")
		out = ""
		db.Raw("EXPLAIN ANALYZE SELECT * FROM ledger_entries WHERE account_id = ? AND ((created_at < ?) OR (created_at = ? AND id < ?)) ORDER BY created_at DESC, id DESC LIMIT 21",
			acct.ID, cursorRow.CreatedAt, cursorRow.CreatedAt, cursorRow.ID).Scan(&out)
		fmt.Println(out)
	} else {
		fmt.Println("\n=== SQLite EXPLAIN QUERY PLAN (Tuple) ===")
		var plans []map[string]any
		db.Raw("EXPLAIN QUERY PLAN SELECT * FROM ledger_entries WHERE account_id = ? AND (created_at, id) < (?, ?) ORDER BY created_at DESC, id DESC LIMIT 21",
			acct.ID, cursorRow.CreatedAt, cursorRow.ID).Scan(&plans)
		for _, p := range plans {
			fmt.Printf("%v\n", p["detail"])
		}
	}
}
