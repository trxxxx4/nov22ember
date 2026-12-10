package router

import (
	"context"
	"hash/fnv"
	"log"
	"project/internal/models"
)

type Router struct {
	routes []chan<- models.ProcessedEvent
}

func NewRouter(routes []chan<- models.ProcessedEvent) *Router {
	return &Router{routes: routes}
}

func (r *Router) getIndex(productID string) int {
	hash := fnv.New32a()
	hash.Write([]byte(productID))

	return int(hash.Sum32()) % len(r.routes)
}

func (r *Router) Route(ctx context.Context, event models.ProcessedEvent) error {
	for {
		select {
		case <-ctx.Done():
			log.Print("context cancelled")
			return nil
		case r.routes[r.getIndex(event.Event.ProductID)] <- event:
			return nil
		}
	}
}
