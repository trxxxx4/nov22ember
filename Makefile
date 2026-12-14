include .env
export


aggr:
	- go run  ./cmd/aggregator

gen:
	go run ./cmd/generator