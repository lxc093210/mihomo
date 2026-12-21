package route

import (
	"encoding/json"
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
	r.Get("/decisions", func(w http.ResponseWriter, r *http.Request) {
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if limit <= 0 {
			limit = 100
		}
		render.JSON(w, r, render.M{"decisions": smartselect.Decisions(limit)})
	})
	r.Get("/avoid", func(w http.ResponseWriter, r *http.Request) {
		render.JSON(w, r, render.M{"avoid": smartselect.AvoidList()})
	})
	r.Post("/avoid", func(w http.ResponseWriter, r *http.Request) {
		var body smartselect.AvoidEntry
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Node == "" {
			render.Status(r, http.StatusBadRequest)
			render.JSON(w, r, render.M{"message": "node required"})
			return
		}
		smartselect.AddAvoid(body.Group, body.Node)
		render.JSON(w, r, render.M{"avoid": smartselect.AvoidList()})
	})
	r.Delete("/avoid", func(w http.ResponseWriter, r *http.Request) {
		var body smartselect.AvoidEntry
		_ = json.NewDecoder(r.Body).Decode(&body) // empty body = clear all
		smartselect.RemoveAvoid(body.Group, body.Node)
		render.JSON(w, r, render.M{"avoid": smartselect.AvoidList()})
	})
	return r
}
