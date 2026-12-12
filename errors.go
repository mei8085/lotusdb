package lotusdb

import "errors"

var (
	ErrKeyIsEmpty                    = errors.New("the key is empty")
	ErrKeyNotFound                   = errors.New("key not found in database")
	ErrDatabaseIsUsing               = errors.New("the database directory is used by another process")
	ErrReadOnlyBatch                 = errors.New("the batch is read only")
	ErrBatchCommitted                = errors.New("the batch is committed")
	ErrDBClosed                      = errors.New("the database is closed")
	ErrDBDirectoryISEmpty            = errors.New("the database directory path can not be empty")
	ErrWaitMemtableSpaceTimeOut      = errors.New("wait memtable space timeout, try again later")
	ErrDBIteratorUnsupportedTypeHASH = errors.New("hash index does not support iterator")
	// ErrValueLogCorrupted is returned when a record can not be safely read from
	// the value log, for example because the value log was truncated or its tail
	// was corrupted. It is a controlled error instead of a panic.
	ErrValueLogCorrupted = errors.New("the value log record is corrupted or truncated")
)
