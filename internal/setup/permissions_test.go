package setup

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

// S0 y S8: todo lo que deja el asistente es privado aunque la carpeta no lo sea: la base temporal, la
// definitiva y los restos de una base anterior que se apartan.
func TestSetupFilesArePrivate_S0(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows no usa permisos de Unix")
	}
	t.Parallel()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(dir, store.DBFileName)
	orphanSidecars(t, dbPath, "cl_00000000000000000000000000000001")
	for _, suf := range []string{"-wal", "-shm"} {
		if err := os.Chmod(dbPath+suf, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	check := func(pattern string, want int) {
		t.Helper()
		paths, err := filepath.Glob(filepath.Join(dir, pattern))
		if err != nil || len(paths) != want {
			t.Errorf("%s: se esperaban %d archivos y hay %v (err=%v)", pattern, want, paths, err)
		}
		for _, path := range paths {
			if fi, err := os.Stat(path); err != nil {
				t.Error(err)
			} else if perm := fi.Mode().Perm(); perm != 0o600 {
				t.Errorf("%s tiene permisos %#o", filepath.Base(path), perm)
			}
		}
	}
	svc, err := New(Options{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	svc.stepHook = func(step string) error {
		if step == "save_records" {
			check(".heraldmesh.db.setup-*", 3) // la base temporal, su -wal y su -shm
		}
		return nil
	}
	res, err := svc.Create(context.Background(), CreateRequest{
		Code: svc.CurrentCode(), Username: "dylan", Password: "super-secret-password-123", NodeID: "n1",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		res.Node.Cluster.Stop()
		_ = res.Node.Store.Close()
	}()
	check("*", 6) // la base, -wal, -shm, cluster.key y los dos restos apartados
}
