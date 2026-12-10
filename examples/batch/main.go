package main

import (
	"github.com/lotusdblabs/lotusdb/v2"
)

// this file shows how to use the batch operations of LotusDB
func main() {
	// specify the options
	options := lotusdb.DefaultOptions
	options.DirPath = "/tmp/lotusdb_batch"

	// open a database
	db, err := lotusdb.Open(options)
	if err != nil {
		panic(err)
	}
	defer func() {
		_ = db.Close()
	}()

	// create a batch
	batch := db.NewBatch(lotusdb.DefaultBatchOptions)

	// set a key
	_ = batch.Put([]byte("name"), []byte("lotusdb"))

	// get a key
	val, _ := batch.Get([]byte("name"))
	println(string(val))

	// delete a key
	_ = batch.Delete([]byte("name"))

	// commit the batch
	_ = batch.Commit()

	// _ = batch.Put([]byte("name1"), []byte("lotusdb1")) // don't do this!!!

	// if you want to give up a batch instead of committing it,
	// call Rollback: its pending writes are discarded, nothing touches
	// the WAL or the memtable, and the database lock is released so
	// other writers can continue.
	rollbackBatch := db.NewBatch(lotusdb.DefaultBatchOptions)
	_ = rollbackBatch.Put([]byte("abandoned"), []byte("value"))
	_ = rollbackBatch.Rollback()
}
