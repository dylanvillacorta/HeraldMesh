package app

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"

	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

// mustOpenReadOnly indica si hay que abrir la base en modo degradado (S3). Hay que decidirlo antes:
// si quedaron los archivos -wal y -shm de un corte, SQLite abre sin error una base en un volumen de
// solo lectura y el fallo aparece después, en cada escritura.
//
// Un disco lleno no cuenta: ese nodo sí puede volver a escribir cuando haya sitio (S2).
func (a *App) mustOpenReadOnly() bool {
	dbPath := filepath.Join(a.opts.DataDir, store.DBFileName)
	if canWrite(dbPath) && canCreateIn(a.opts.DataDir) {
		return false
	}
	if wal, err := os.Stat(dbPath + "-wal"); err == nil && wal.Size() > 0 && !canCreateIn(os.TempDir()) {
		// Los últimos cambios están en el -wal. El modo degradado los lee de una copia temporal; sin
		// carpeta donde ponerla los ignoraría, y es peor perderlos que mostrar un error de disco.
		a.logger.Warn("la carpeta de datos es de solo lectura y no hay carpeta temporal para copiar la base; se lee en su sitio", "temp_dir", os.TempDir())
		return false
	}
	return true
}

func canWrite(path string) bool {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return !isReadOnlyError(err)
	}
	_ = f.Close()
	return true
}

func canCreateIn(dir string) bool {
	f, err := os.CreateTemp(dir, ".heraldmesh-escritura-*")
	if err != nil {
		return !isReadOnlyError(err) && !errors.Is(err, fs.ErrNotExist)
	}
	_ = f.Close()
	_ = os.Remove(f.Name())
	return true
}

func isReadOnlyError(err error) bool {
	return errors.Is(err, fs.ErrPermission) || errors.Is(err, syscall.EROFS)
}
