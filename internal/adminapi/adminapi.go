package adminapi

import (
	"io/fs"
	"log/slog"
	"net/http"
	"time"

	"github.com/dylanvillacorta/heraldmesh/internal/cluster"
	"github.com/dylanvillacorta/heraldmesh/internal/delivery"
	"github.com/dylanvillacorta/heraldmesh/internal/setup"
	"github.com/dylanvillacorta/heraldmesh/internal/state"
	"github.com/dylanvillacorta/heraldmesh/internal/store"
)

// Runtime son los componentes de un nodo configurado y en marcha.
type Runtime struct {
	NodeID  string
	State   *state.State
	Store   *store.Store
	Engine  *delivery.Engine
	Cluster *cluster.Cluster
}

// Options reúne lo que el servidor privado necesita del arranque.
type Options struct {
	Setup   *setup.Service
	Runtime func() *Runtime // nil mientras el nodo no esté configurado y en marcha
	Panel   fs.FS
	Logger  *slog.Logger
	Now     func() time.Time
}

// New devuelve el manejador del puerto privado: /api y los archivos del panel.
func New(opts Options) http.Handler {
	return newServer(opts)
}
