// Package web expone los archivos estáticos compilados del panel web.
package web

import (
	"embed"
	"io/fs"
)

//go:embed all:dist
var distFiles embed.FS

// DistFS devuelve el sistema de archivos raíz correspondiente a web/dist.
func DistFS() fs.FS {
	sub, err := fs.Sub(distFiles, "dist")
	if err != nil {
		panic("web: no se pudo abrir el subdirectorio embebido dist: " + err.Error())
	}
	return sub
}
