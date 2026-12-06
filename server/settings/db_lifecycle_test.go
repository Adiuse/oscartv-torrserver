package settings

import (
	"sync"
	"testing"
)

func TestSettingsRestartReopensBboltAndPreservesData(t *testing.T) {
	oldPath := Path
	oldReadOnly := ReadOnly
	oldSearchWA := SearchWA
	oldBTsets := BTsets
	oldTDB := tdb
	oldBboltDB := globalBboltDB
	oldJsonDB := globalJsonDB

	Path = t.TempDir()
	ReadOnly = false
	SearchWA = false
	BTsets = nil
	tdb = nil
	globalBboltDB = nil
	globalJsonDB = nil

	t.Cleanup(func() {
		CloseDB()

		if globalBboltDB != nil {
			globalBboltDB.CloseDB()
		}

		Path = oldPath
		ReadOnly = oldReadOnly
		SearchWA = oldSearchWA
		BTsets = oldBTsets
		tdb = oldTDB
		globalBboltDB = oldBboltDB
		globalJsonDB = oldJsonDB
	})

	t.Setenv("TS_MIGRATION_MODE", "")
	t.Setenv("TS_SETTINGS_STORAGE", "json")
	t.Setenv("TS_VIEWED_STORAGE", "bbolt")

	if err := InitSets(false, false); err != nil {
		t.Fatalf("initial settings initialization failed: %v", err)
	}

	current := NewTDB()
	if current == nil {
		t.Fatal("initial BBolt database is unavailable")
	}

	const bucket = "RestartRegression"
	const key = "persistent"
	const value = `{"value":"preserved"}`

	current.Set(bucket, key, []byte(value))

	if got := string(current.Get(bucket, key)); got != value {
		t.Fatalf("initial value mismatch: got %q", got)
	}

	for cycle := 1; cycle <= 3; cycle++ {
		closedCache := tdb
		closedDB := current

		CloseDB()
		CloseDB()

		if globalBboltDB != nil {
			t.Fatalf("cycle %d: closed BBolt singleton was retained", cycle)
		}

		if got := closedDB.Get(bucket, key); got != nil {
			t.Fatalf("cycle %d: closed BBolt database remained readable", cycle)
		}

		if got := closedCache.Get(bucket, key); got != nil {
			t.Fatalf("cycle %d: closed cache remained readable", cycle)
		}

		if err := InitSets(false, false); err != nil {
			t.Fatalf("cycle %d: settings restart or migration failed: %v", cycle, err)
		}

		current = NewTDB()
		if current == nil {
			t.Fatalf("cycle %d: BBolt database was not reopened", cycle)
		}

		if current == closedDB {
			t.Fatalf("cycle %d: closed BBolt instance was reused", cycle)
		}

		if got := string(current.Get(bucket, key)); got != value {
			t.Fatalf("cycle %d: persisted value mismatch: got %q", cycle, got)
		}

		// Late operations on a retired instance must not affect the new one.
		closedDB.Set(bucket, key, []byte(`{"value":"invalid"}`))
		closedDB.Rem(bucket, key)
		closedDB.Clear(bucket)
		closedDB.CloseDB()
		closedCache.CloseDB()

		if NewTDB() != current {
			t.Fatalf("cycle %d: stale close invalidated the active singleton", cycle)
		}

		if got := string(current.Get(bucket, key)); got != value {
			t.Fatalf("cycle %d: stale operations modified persisted data", cycle)
		}
	}
}

func TestBboltConcurrentCloseAndOperations(t *testing.T) {
	oldPath := Path
	oldBboltDB := globalBboltDB

	Path = t.TempDir()
	globalBboltDB = nil

	t.Cleanup(func() {
		if globalBboltDB != nil {
			globalBboltDB.CloseDB()
		}

		Path = oldPath
		globalBboltDB = oldBboltDB
	})

	db := NewTDB()
	if db == nil {
		t.Fatal("failed to open BBolt database")
	}

	db.Set("Persistent", "key", []byte("preserved"))

	start := make(chan struct{})
	var wg sync.WaitGroup

	for worker := 0; worker < 4; worker++ {
		wg.Add(1)

		go func() {
			defer wg.Done()
			<-start

			for i := 0; i < 10; i++ {
				db.Set("Concurrent", "key", []byte("value"))
				db.Get("Concurrent", "key")
				db.List("Concurrent")
				db.Rem("Concurrent", "key")
				db.Clear("Concurrent")
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start

		db.CloseDB()
		db.CloseDB()
	}()

	close(start)
	wg.Wait()

	reopened := NewTDB()
	if reopened == nil || reopened == db {
		t.Fatal("failed to reopen a fresh BBolt instance")
	}

	if got := string(reopened.Get("Persistent", "key")); got != "preserved" {
		t.Fatalf("persistent data was modified: %q", got)
	}
}

func TestDBReadCacheConcurrentCloseAndOperations(t *testing.T) {
	cache := NewDBReadCache(&stubDB{})

	start := make(chan struct{})
	var wg sync.WaitGroup

	for worker := 0; worker < 4; worker++ {
		wg.Add(1)

		go func() {
			defer wg.Done()
			<-start

			for i := 0; i < 10; i++ {
				cache.Set("Viewed", "key", []byte("value"))
				cache.Get("Viewed", "key")
				cache.List("Viewed")
				cache.Rem("Viewed", "key")
				cache.Clear("Viewed")
			}
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start

		cache.CloseDB()
		cache.CloseDB()
	}()

	close(start)
	wg.Wait()

	if got := cache.Get("Viewed", "key"); got != nil {
		t.Fatal("closed cache returned data")
	}

	if got := cache.List("Viewed"); got != nil {
		t.Fatal("closed cache returned entries")
	}
}
