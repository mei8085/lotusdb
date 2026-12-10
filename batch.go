package lotusdb

import (
	"fmt"
	"sync"

	"github.com/bwmarrin/snowflake"
	"github.com/rosedblabs/diskhash"
)

// Batch is a batch operations of the database.
// If readonly is true, you can only get data from the batch by Get method.
// An error will be returned if you try to use Put or Delete method.
//
// If readonly is false, you can use Put and Delete method to write data to the batch.
// The data will be written to the database when you call Commit method.
//
// Batch is not a transaction, it does not guarantee isolation.
// But it can guarantee atomicity, consistency and durability(if the Sync options is true).
//
// You must call Commit or Rollback when you are done with the batch,
// otherwise the DB will be locked. Rollback discards every pending write:
// nothing is appended to the WAL and nothing is applied to the memtable,
// and the lock held by the batch is released so other writers can proceed.
// Neither Commit nor Rollback can be used again once the batch has finished,
// and calling Rollback more than once is safe and does not affect other batches.
type Batch struct {
	db            *DB
	pendingWrites map[string]*LogRecord
	options       BatchOptions
	mu            sync.RWMutex
	committed     bool
	rolledBack    bool
	batchID       *snowflake.Node
}

// NewBatch creates a new Batch instance.
func (db *DB) NewBatch(options BatchOptions) *Batch {
	batch := &Batch{
		db:        db,
		options:   options,
		committed: false,
	}
	if !options.ReadOnly {
		batch.pendingWrites = make(map[string]*LogRecord)
		node, err := snowflake.NewNode(1)
		if err != nil {
			panic(fmt.Sprintf("snowflake.NewNode(1) failed: %v", err))
		}
		batch.batchID = node
	}
	batch.lock()
	return batch
}

func makeBatch() interface{} {
	node, err := snowflake.NewNode(1)
	if err != nil {
		panic(fmt.Sprintf("snowflake.NewNode(1) failed: %v", err))
	}
	return &Batch{
		options: DefaultBatchOptions,
		batchID: node,
	}
}

func (b *Batch) init(rdonly, sync bool, disableWal bool, db *DB) *Batch {
	b.options.ReadOnly = rdonly
	b.options.Sync = sync
	b.options.DisableWal = disableWal
	b.db = db
	b.lock()
	return b
}

func (b *Batch) withPendingWrites() {
	b.pendingWrites = make(map[string]*LogRecord)
}

func (b *Batch) reset() {
	b.db = nil
	b.pendingWrites = nil
	b.committed = false
	b.rolledBack = false
}

// finished reports whether the batch has already been committed or rolled back.
// A finished batch can never publish its pending writes again.
// It must be called with b.mu held.
func (b *Batch) finished() bool {
	return b.committed || b.rolledBack
}

// finishedErr returns the error describing why the batch can no longer be used.
// It must be called with b.mu held.
func (b *Batch) finishedErr() error {
	if b.committed {
		return ErrBatchCommitted
	}
	return ErrBatchRolledBack
}

func (b *Batch) lock() {
	if b.options.ReadOnly {
		b.db.mu.RLock()
	} else {
		b.db.mu.Lock()
	}
}

func (b *Batch) unlock() {
	if b.options.ReadOnly {
		b.db.mu.RUnlock()
	} else {
		b.db.mu.Unlock()
	}
}

// Put adds a key-value pair to the batch for writing.
func (b *Batch) Put(key []byte, value []byte) error {
	if len(key) == 0 {
		return ErrKeyIsEmpty
	}
	if b.db.closed {
		return ErrDBClosed
	}
	if b.options.ReadOnly {
		return ErrReadOnlyBatch
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.finished() {
		return b.finishedErr()
	}
	// write to pendingWrites
	b.pendingWrites[string(key)] = &LogRecord{
		Key:   key,
		Value: value,
		Type:  LogRecordNormal,
	}

	return nil
}

// Get retrieves the value associated with a given key from the batch.
func (b *Batch) Get(key []byte) ([]byte, error) {
	if len(key) == 0 {
		return nil, ErrKeyIsEmpty
	}
	if b.db.closed {
		return nil, ErrDBClosed
	}

	b.mu.RLock()
	if b.finished() {
		err := b.finishedErr()
		b.mu.RUnlock()
		return nil, err
	}
	// get from pendingWrites
	if b.pendingWrites != nil {
		if record := b.pendingWrites[string(key)]; record != nil {
			if record.Type == LogRecordDeleted {
				b.mu.RUnlock()
				return nil, ErrKeyNotFound
			}
			b.mu.RUnlock()
			return record.Value, nil
		}
	}
	b.mu.RUnlock()

	// get from memtables
	tables := b.db.getMemTables()
	for _, table := range tables {
		deleted, value := table.get(key)
		if deleted {
			return nil, ErrKeyNotFound
		}
		if len(value) != 0 {
			return value, nil
		}
	}

	// get from index
	var value []byte
	var matchKey func(diskhash.Slot) (bool, error)
	if b.db.options.IndexType == Hash {
		matchKey = MatchKeyFunc(b.db, key, nil, &value)
	}

	position, err := b.db.index.Get(key, matchKey)
	if err != nil {
		return nil, err
	}

	if b.db.options.IndexType == Hash {
		if value == nil {
			return nil, ErrKeyNotFound
		}
		return value, nil
	}
	if position == nil {
		return nil, ErrKeyNotFound
	}
	record, err := b.db.vlog.read(position)
	if err != nil {
		return nil, err
	}
	return record.value, nil
}

// Delete marks a key for deletion in the batch.
func (b *Batch) Delete(key []byte) error {
	if len(key) == 0 {
		return ErrKeyIsEmpty
	}
	if b.db.closed {
		return ErrDBClosed
	}
	if b.options.ReadOnly {
		return ErrReadOnlyBatch
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.finished() {
		return b.finishedErr()
	}
	b.pendingWrites[string(key)] = &LogRecord{
		Key:  key,
		Type: LogRecordDeleted,
	}

	return nil
}

// Exist checks if the key exists in the database.
func (b *Batch) Exist(key []byte) (bool, error) {
	if len(key) == 0 {
		return false, ErrKeyIsEmpty
	}
	if b.db.closed {
		return false, ErrDBClosed
	}

	b.mu.RLock()
	if b.finished() {
		err := b.finishedErr()
		b.mu.RUnlock()
		return false, err
	}
	// check if the key exists in pendingWrites
	if b.pendingWrites != nil {
		if record := b.pendingWrites[string(key)]; record != nil {
			b.mu.RUnlock()
			return record.Type != LogRecordDeleted, nil
		}
	}
	b.mu.RUnlock()

	// get from memtables
	tables := b.db.getMemTables()
	for _, table := range tables {
		deleted, value := table.get(key)
		if deleted {
			return false, nil
		}
		if len(value) != 0 {
			return true, nil
		}
	}

	// check if the key exists in index
	var value []byte
	var matchKeyFunc func(diskhash.Slot) (bool, error)
	if b.db.options.IndexType == Hash {
		matchKeyFunc = MatchKeyFunc(b.db, key, nil, &value)
	}
	pos, err := b.db.index.Get(key, matchKeyFunc)
	if err != nil {
		return false, err
	}
	if b.db.options.IndexType == Hash {
		return value != nil, nil
	}
	return pos != nil, nil
}

// Commit commits the batch, if the batch is readonly or empty, it will return directly.
//
// It will iterate the pendingWrites and write the data to the database,
// then write a record to indicate the end of the batch to guarantee atomicity.
// Finally, it will write the index.
//
// A batch that has already been committed or rolled back can not be committed again,
// and the lock it holds is not touched by such a rejected call.
func (b *Batch) Commit() error {
	if b.db.closed {
		// keep the historical behavior: closing through Commit releases the lock.
		b.unlock()
		return ErrDBClosed
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	// check if the batch has already finished.
	// this must run before any early return that releases the database lock,
	// otherwise committing a finished batch again would unlock it twice.
	if b.finished() {
		// the lock has already been released by Commit or Rollback, do not unlock again
		return b.finishedErr()
	}

	if b.options.ReadOnly || len(b.pendingWrites) == 0 {
		b.unlock()
		return nil
	}

	// wait for memtable space
	if err := b.db.waitMemtableSpace(); err != nil {
		b.unlock()
		return err
	}
	batchID := b.batchID.Generate()
	// call memtable put batch
	err := b.db.activeMem.putBatch(b.pendingWrites, batchID, b.options.WriteOptions)
	if err != nil {
		b.unlock()
		return err
	}

	b.committed = true
	b.unlock()
	return nil
}

// Rollback abandons the batch and releases the database lock it acquired in NewBatch.
// All pending writes are simply discarded: they are never appended to the WAL and
// never applied to the visible memtable, so independent batches are able to commit
// afterwards and observers can never read the abandoned data.
//
// After Rollback returns the batch is finished and can no longer publish its writes;
// Put, Delete, Get, Exist and Commit on it return an error. Calling Rollback more
// than once, or on an already committed batch, is harmless and does not affect any
// other batch or transaction. Read-only batches can be rolled back as well.
func (b *Batch) Rollback() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	// the batch has already been committed or rolled back,
	// its lock has already been released, so there is nothing to do.
	if b.finished() {
		return b.finishedErr()
	}

	// discard the pending writes, they must never become visible.
	b.pendingWrites = nil
	b.rolledBack = true
	b.unlock()
	return nil
}
