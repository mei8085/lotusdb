package lotusdb

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// copyDBDir copies all regular files from src to dst, so that a fresh database
// directory can be used for every truncation state.
func copyDBDir(t *testing.T, src, dst string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(dst, os.ModePerm))
	entries, err := os.ReadDir(src)
	require.NoError(t, err)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(src, entry.Name()))
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dst, entry.Name()), data, 0o600))
	}
}

// findValueLogSegment returns the path of the first value log segment of the
// given partition.
func findValueLogSegment(t *testing.T, dir string, partition int) string {
	t.Helper()
	suffix := fmt.Sprintf(".VLOG.%d", partition)
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), suffix) {
			return filepath.Join(dir, entry.Name())
		}
	}
	t.Fatalf("value log segment with suffix %q not found in %s", suffix, dir)
	return ""
}

// TestValueLogTruncatedTailRead makes sure that reading old keys after the tail
// of the value log was truncated never panics, and only ever returns the
// original value, ErrKeyNotFound or ErrValueLogCorrupted. The check is repeated
// after more records are written and flushed on top of the truncated value log,
// to make sure stale index positions can not expose the newly written records.
func TestValueLogTruncatedTailRead(t *testing.T) {
	for _, indexType := range []IndexType{BTree, Hash} {
		indexType := indexType
		t.Run(fmt.Sprintf("index-type-%d", indexType), func(t *testing.T) {
			testValueLogTruncatedTailRead(t, indexType)
		})
	}
}

func testValueLogTruncatedTailRead(t *testing.T, indexType IndexType) {
	srcDir := t.TempDir()
	opts := DefaultOptions
	opts.DirPath = srcDir
	opts.PartitionNum = 1
	opts.IndexType = indexType
	opts.AutoCompactSupport = false

	db, err := Open(opts)
	require.NoError(t, err)

	const numKeys = 16
	originals := make(map[string][]byte, numKeys)
	for i := 0; i < numKeys; i++ {
		key := []byte(fmt.Sprintf("old-key-%03d", i))
		value := []byte(fmt.Sprintf("old-value-%03d-%s", i, strings.Repeat("x", 48)))
		require.NoError(t, db.Put(key, value))
		originals[string(key)] = value
	}

	// flush everything to index and value log, then close.
	db.flushMemtable(db.activeMem)
	require.NoError(t, db.Sync())
	require.NoError(t, db.Close())

	vlogPath := findValueLogSegment(t, srcDir, 0)
	info, err := os.Stat(vlogPath)
	require.NoError(t, err)
	fileSize := info.Size()
	require.Greater(t, fileSize, int64(0))

	// Sorted keys keep the assertions deterministic.
	keys := make([]string, 0, numKeys)
	for i := 0; i < numKeys; i++ {
		keys = append(keys, fmt.Sprintf("old-key-%03d", i))
	}

	checkOldKeys := func(t *testing.T, sub *DB, stage string) {
		t.Helper()
		for _, key := range keys {
			want := originals[key]
			var got []byte
			var getErr error
			func() {
				defer func() {
					if r := recover(); r != nil {
						t.Errorf("%s: Get(%q) panicked: %v", stage, key, r)
					}
				}()
				got, getErr = sub.Get([]byte(key))
			}()

			if getErr == nil {
				assert.Equalf(t, want, got, "%s: Get(%q) returned a wrong value", stage, key)
				continue
			}
			assert.Truef(t,
				errors.Is(getErr, ErrKeyNotFound) || errors.Is(getErr, ErrValueLogCorrupted),
				"%s: Get(%q) returned unexpected error: %v", stage, key, getErr)
		}
	}

	const truncationStates = 50
	for i := 0; i < truncationStates; i++ {
		length := fileSize * int64(i) / int64(truncationStates)
		t.Run(fmt.Sprintf("truncate-to-%d", length), func(t *testing.T) {
			dstDir := filepath.Join(t.TempDir(), "db")
			copyDBDir(t, srcDir, dstDir)
			require.NoError(t, os.Truncate(filepath.Join(dstDir, filepath.Base(vlogPath)), length))

			subOpts := opts
			subOpts.DirPath = dstDir
			sub, err := Open(subOpts)
			require.NoError(t, err)
			defer func() {
				require.NoError(t, sub.Close())
			}()

			checkOldKeys(t, sub, "after truncation")

			// Continue writing after the truncated tail. Once these records are
			// flushed and synced, old index positions may point into the newly
			// written data, but they must never decode to those records.
			for j := 0; j < 8; j++ {
				key := []byte(fmt.Sprintf("new-key-%03d", j))
				value := []byte(fmt.Sprintf("new-value-%03d-%s", j, strings.Repeat("y", 64)))
				require.NoError(t, sub.Put(key, value))
			}
			sub.flushMemtable(sub.activeMem)
			require.NoError(t, sub.Sync())

			checkOldKeys(t, sub, "after continued writes flushed")
		})
	}
}

func TestDecodeValueLogRecordCorrupted(t *testing.T) {
	valid := []byte("invalid buffer that is too short")

	tests := []struct {
		name string
		buf  []byte
	}{
		{"empty", nil},
		{"shorter than header", make([]byte, 10)},
		{"shorter than key size", make([]byte, 19)},
		{"declared key larger than buffer", func() []byte {
			buf := make([]byte, 20)
			// key length = 1000, but the buffer has no key bytes.
			buf[16] = 0xe8
			buf[17] = 0x03
			return buf
		}()},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Nil(t, decodeValueLogRecord(tt.buf))
		})
	}

	// A valid record still decodes.
	record := &ValueLogRecord{key: []byte("k"), value: valid}
	decoded := decodeValueLogRecord(encodeValueLogRecord(record))
	require.NotNil(t, decoded)
	assert.Equal(t, record.key, decoded.key)
	assert.Equal(t, record.value, decoded.value)
}
