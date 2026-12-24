package server

import (
	"testing"

	"github.com/AgnibhaRay/sider/v2/engine"
)

// eachStore runs a test against the fake and the real engine.
func eachStore(t *testing.T, test func(t *testing.T, store Store)) {
	t.Run("fake", func(t *testing.T) { test(t, newFakeStore()) })
	t.Run("engine", func(t *testing.T) {
		test(t, realStore(t))
	})
}

func realStore(t *testing.T) *engine.DB {
	t.Helper()
	// These tests are about protocols, so they do not wait for the disk. The
	// small memtable makes reads go through tables as well.
	db, err := engine.Open(engine.Options{
		Dir: t.TempDir(), Sync: engine.SyncNever, MemtableEntries: 2000, Logger: quietLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return db
}
