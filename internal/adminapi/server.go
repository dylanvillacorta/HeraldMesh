package adminapi

import (
	"io"
	"log/slog"
	"net/http"
	"time"
)

type server struct {
	opts   Options
	logger *slog.Logger
	now    func() time.Time
	mux    *http.ServeMux
}

func newServer(opts Options) *server {
	s := &server{opts: opts, logger: opts.Logger, now: opts.Now, mux: http.NewServeMux()}
	if s.logger == nil {
		s.logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	if s.now == nil {
		s.now = time.Now
	}
	return s
}

func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}
