package store

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/model"
)

// wantPrivate exige que existan los archivos y que solo pueda leerlos el usuario del servicio.
func wantPrivate(t *testing.T, paths ...string) {
	t.Helper()
	for _, path := range paths {
		fi, err := os.Stat(path)
		if err != nil {
			t.Error(err)
		} else if perm := fi.Mode().Perm(); perm != 0o600 {
			t.Errorf("%s: permisos %#o, se esperaba 0600", filepath.Base(path), perm)
		}
	}
}

func sharedDir(t *testing.T) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("Windows no usa permisos de Unix")
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

// S0: la base y sus auxiliares son privados aunque la carpeta no lo sea, también la copia temporal del
// modo degradado y una base que ya existía con permisos más abiertos.
func TestPrivateFiles_S0(t *testing.T) {
	path := filepath.Join(sharedDir(t), DBFileName)
	kr := newTestKeyring(t)
	files := []string{path, path + "-wal", path + "-shm"}
	open := func() *Store {
		t.Helper()
		st, err := Open(Options{Path: path, Keyring: kr})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		return st
	}

	st := open()
	st.EnqueueMessage(testMessage("m-privado", "tk_1", model.FormatTime(time.Now()), model.DeliveryPending))
	if err := st.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	wantPrivate(t, files...)

	// Modo degradado con la base en marcha: hay -wal y se lee de una copia.
	ro, err := Open(Options{Path: path, Keyring: kr, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if ro.tempDir == "" {
		t.Fatal("no se usó una copia temporal")
	}
	if _, err := ro.LoadPendingMessages(); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(ro.tempDir); err != nil || fi.Mode().Perm() != 0o700 {
		t.Errorf("carpeta temporal: %v, %v", fi.Mode(), err)
	}
	entries, err := os.ReadDir(ro.tempDir)
	if err != nil || len(entries) < 2 {
		t.Fatalf("copia temporal con %d archivos: %v", len(entries), err)
	}
	for _, e := range entries {
		wantPrivate(t, filepath.Join(ro.tempDir, e.Name()))
	}
	if err := ro.Close(); err != nil {
		t.Fatal(err)
	}

	// Una versión anterior los dejó abiertos: se copian como tras un corte, con -wal y -shm.
	old := filepath.Join(sharedDir(t), DBFileName)
	for _, suf := range []string{"", "-wal", "-shm"} {
		if err := copyFile(path+suf, old+suf); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(old+suf, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	path = old
	upgraded := open()
	wantPrivate(t, old, old+"-wal", old+"-shm")
	if pending, err := upgraded.LoadPendingMessages(); err != nil || len(pending) != 1 {
		t.Errorf("tras cerrar los permisos hay %d pendientes: %v", len(pending), err)
	}
}

// S0 y S3: cerrar los permisos no da escritura a una base que no la tenía.
func TestPrivateFilesKeepReadOnly_S0_S3(t *testing.T) {
	path := filepath.Join(sharedDir(t), DBFileName)
	if os.Geteuid() == 0 {
		t.Skip("a root no le afectan los permisos")
	}
	kr := newTestKeyring(t)
	st, err := Open(Options{Path: path, Keyring: kr})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o444); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	ro, err := Open(Options{Path: path, Keyring: kr, Logger: slog.New(slog.NewTextHandler(&logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	if !ro.IsReadOnly() {
		t.Error("la base quedó con escritura")
	}
	if fi, err := os.Stat(path); err != nil || fi.Mode().Perm() != 0o400 {
		t.Errorf("permisos %v, %v", fi.Mode(), err)
	}
}
