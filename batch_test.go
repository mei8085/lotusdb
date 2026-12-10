package lotusdb

import (
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func openTestDB(t *testing.T, name string) *DB {
	t.Helper()
	path, err := os.MkdirTemp("", name)
	require.NoError(t, err)
	options := DefaultOptions
	options.DirPath = path
	db, err := Open(options)
	require.NoError(t, err)
	return db
}

// TestBatchRollbackDiscardsWrites verifies that a rolled back batch leaves
// no trace of its pending writes: nothing is readable through the DB and the
// data never lands in the visible memtable.
func TestBatchRollbackDiscardsWrites(t *testing.T) {
	db := openTestDB(t, "db-test-batch-rollback")
	defer destroyDB(db)

	batch := db.NewBatch(DefaultBatchOptions)
	require.NoError(t, batch.Put([]byte("rollback-key"), []byte("rollback-value")))
	require.NoError(t, batch.Delete([]byte("other-key")))

	// the pending write must be visible only inside the batch itself.
	val, err := batch.Get([]byte("rollback-key"))
	require.NoError(t, err)
	assert.Equal(t, []byte("rollback-value"), val)

	require.NoError(t, batch.Rollback())

	// the abandoned data must not be readable from the database.
	_, err = db.Get([]byte("rollback-key"))
	assert.ErrorIs(t, err, ErrKeyNotFound)

	_, err = db.Get([]byte("other-key"))
	assert.ErrorIs(t, err, ErrKeyNotFound)

	// nothing was applied to the visible memtable either.
	for _, table := range db.getMemTables() {
		deleted, value := table.get([]byte("rollback-key"))
		assert.False(t, deleted)
		assert.Nil(t, value)
	}
}

// TestBatchRollbackReleasesLock verifies that after a batch is abandoned,
// independent writers are not blocked and can commit successfully.
func TestBatchRollbackReleasesLock(t *testing.T) {
	db := openTestDB(t, "db-test-batch-rollback-lock")
	defer destroyDB(db)

	abandoned := db.NewBatch(DefaultBatchOptions)
	require.NoError(t, abandoned.Put([]byte("abandoned"), []byte("value")))

	committed := make(chan error, 1)
	go func() {
		other := db.NewBatch(DefaultBatchOptions)
		putErr := other.Put([]byte("independent"), []byte("writer"))
		if putErr != nil {
			committed <- putErr
			return
		}
		committed <- other.Commit()
	}()

	// the independent writer is blocked until the abandoned batch gives up.
	select {
	case err := <-committed:
		t.Fatalf("independent writer should be blocked before rollback, got: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	require.NoError(t, abandoned.Rollback())

	select {
	case err := <-committed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("independent writer was still blocked after rollback")
	}

	val, err := db.Get([]byte("independent"))
	require.NoError(t, err)
	assert.Equal(t, []byte("writer"), val)

	_, err = db.Get([]byte("abandoned"))
	assert.ErrorIs(t, err, ErrKeyNotFound)
}

// TestBatchRollbackIdempotent verifies that finishing a batch repeatedly does
// not panic, does not unlock the database lock an extra time, and does not
// interfere with other batches.
func TestBatchRollbackIdempotent(t *testing.T) {
	db := openTestDB(t, "db-test-batch-rollback-idempotent")
	defer destroyDB(db)

	batch := db.NewBatch(DefaultBatchOptions)
	require.NoError(t, batch.Put([]byte("k1"), []byte("v1")))

	require.NoError(t, batch.Rollback())
	// repeated rollback is safe.
	assert.ErrorIs(t, batch.Rollback(), ErrBatchRolledBack)

	// a rolled back batch can never publish its writes.
	assert.ErrorIs(t, batch.Commit(), ErrBatchRolledBack)
	assert.ErrorIs(t, batch.Put([]byte("k2"), []byte("v2")), ErrBatchRolledBack)
	assert.ErrorIs(t, batch.Delete([]byte("k2")), ErrBatchRolledBack)
	_, err := batch.Get([]byte("k1"))
	assert.ErrorIs(t, err, ErrBatchRolledBack)
	_, err = batch.Exist([]byte("k1"))
	assert.ErrorIs(t, err, ErrBatchRolledBack)

	// other batches keep working normally.
	other := db.NewBatch(DefaultBatchOptions)
	require.NoError(t, other.Put([]byte("after"), []byte("rollback")))
	require.NoError(t, other.Commit())

	// rolling back an already committed batch is harmless as well.
	assert.ErrorIs(t, other.Rollback(), ErrBatchCommitted)
	// double commit is rejected without unlocking the database lock twice.
	assert.ErrorIs(t, other.Commit(), ErrBatchCommitted)

	val, err := db.Get([]byte("after"))
	require.NoError(t, err)
	assert.Equal(t, []byte("rollback"), val)
}

// TestBatchRollbackReadOnly verifies read-only batches can be finished through
// Rollback, releasing their read lock so writers can proceed.
func TestBatchRollbackReadOnly(t *testing.T) {
	db := openTestDB(t, "db-test-batch-rollback-readonly")
	defer destroyDB(db)

	readBatch := db.NewBatch(BatchOptions{ReadOnly: true})
	_, err := readBatch.Get([]byte("missing"))
	assert.ErrorIs(t, err, ErrKeyNotFound)
	require.NoError(t, readBatch.Rollback())
	assert.ErrorIs(t, readBatch.Rollback(), ErrBatchRolledBack)

	// a writer must be able to acquire the lock afterwards.
	require.NoError(t, db.Put([]byte("write"), []byte("ok")))
	val, err := db.Get([]byte("write"))
	require.NoError(t, err)
	assert.Equal(t, []byte("ok"), val)
}

// TestBatchRollbackNothingInWal verifies the requirement at the storage level:
// records of a rolled back batch are never appended to the memtable WAL,
// while a normally committed batch is still recoverable from the WAL.
func TestBatchRollbackNothingInWal(t *testing.T) {
	path, err := os.MkdirTemp("", "db-test-batch-rollback-wal")
	require.NoError(t, err)
	options := DefaultOptions
	options.DirPath = path

	db, err := Open(options)
	require.NoError(t, err)

	abandoned := db.NewBatch(DefaultBatchOptions)
	require.NoError(t, abandoned.Put([]byte("abandoned-wal"), []byte("x")))
	require.NoError(t, abandoned.Rollback())

	committed := db.NewBatch(DefaultBatchOptions)
	require.NoError(t, committed.Put([]byte("committed-wal"), []byte("y")))
	require.NoError(t, committed.Commit())

	activeWAL := db.activeMem.wal

	// double check the raw WAL only contains the committed batch.
	reader := activeWAL.NewReader()
	var sawAbandoned, sawCommitted bool
	for {
		chunk, _, errNext := reader.Next()
		if errNext != nil {
			break
		}
		record := decodeLogRecord(chunk)
		switch string(record.Key) {
		case "abandoned-wal":
			sawAbandoned = true
		case "committed-wal":
			sawCommitted = true
		}
	}
	assert.False(t, sawAbandoned, "rolled back data must never be written to the WAL")
	assert.True(t, sawCommitted, "committed data must be written to the WAL")

	require.NoError(t, db.Close())

	// reopen the database from the WAL.
	db, err = Open(options)
	require.NoError(t, err)
	defer destroyDB(db)

	// the abandoned write never reached the WAL.
	_, err = db.Get([]byte("abandoned-wal"))
	assert.ErrorIs(t, err, ErrKeyNotFound)

	// the committed write is recovered from the WAL.
	val, err := db.Get([]byte("committed-wal"))
	require.NoError(t, err)
	assert.Equal(t, []byte("y"), val)
}

// TestBatchRollbackConcurrentWriters verifies that many batches can be
// abandoned concurrently without affecting batches that commit.
func TestBatchRollbackConcurrentWriters(t *testing.T) {
	db := openTestDB(t, "db-test-batch-rollback-concurrent")
	defer destroyDB(db)

	const goroutines = 20
	var wg sync.WaitGroup
	wg.Add(goroutines * 2)

	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			batch := db.NewBatch(DefaultBatchOptions)
			_ = batch.Put([]byte("dropped"), []byte("dropped-value"))
			_ = batch.Rollback()
			_ = batch.Rollback()
		}()
		go func() {
			defer wg.Done()
			batch := db.NewBatch(DefaultBatchOptions)
			_ = batch.Put([]byte("kept"), []byte("kept-value"))
			if err := batch.Commit(); err != nil {
				t.Errorf("commit failed: %v", err)
				return
			}
			if err := batch.Rollback(); err != ErrBatchCommitted {
				t.Errorf("rollback after commit should return ErrBatchCommitted, got %v", err)
			}
		}()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("concurrent batches deadlocked")
	}

	_, err := db.Get([]byte("dropped"))
	assert.ErrorIs(t, err, ErrKeyNotFound)
	val, err := db.Get([]byte("kept"))
	require.NoError(t, err)
	assert.Equal(t, []byte("kept-value"), val)
}
