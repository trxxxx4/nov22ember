package router

import (
	"hash/fnv"
	"log/slog"
	"project/internal/models"
)

type Router struct {
	routes []chan<- models.ProcessedEvent
	logger *slog.Logger
}

func NewRouter(routes []chan<- models.ProcessedEvent, logger *slog.Logger) *Router {

	return &Router{routes: routes, logger: logger}
}

func (r *Router) getIndex(productID string) int {
	hash := fnv.New32a()
	hash.Write([]byte(productID))

	return int(hash.Sum32()) % len(r.routes)
}

func (r *Router) Route(event models.ProcessedEvent) error {

	r.routes[r.getIndex(event.Event.ProductID)] <- event
	return nil

}
func (r *Router) CloseChans() error {
	for i := range r.routes {
		close(r.routes[i])
	}
	r.logger.Info("butcher router are closed")
	return nil
}
