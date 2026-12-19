package route

import (
	"strconv"

	"github.com/metacubex/mihomo/component/smartselect"

	"github.com/metacubex/chi"
	"github.com/metacubex/chi/render"
	"github.com/metacubex/http"
)

func smartSelectRouter() http.Handler {
	r := chi.NewRouter()
	r.Get("/metrics", func(w http.ResponseWriter, r *http.Request) {
		render.JSON(w, r, smartselect.Metrics())
	})
	r.Get("/events", func(w http.ResponseWriter, r *http.Request) {
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		render.JSON(w, r, render.M{"events": smartselect.Events(limit)})
	})
	return r
}
