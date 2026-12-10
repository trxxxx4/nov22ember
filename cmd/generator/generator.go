package main

import (
	"errors"
	"math/rand/v2"
	"project/internal/models"
	"slices"
)

type Choise struct {
	Item models.EventType
	Rate float64
}

type WeightedPicker struct {
	items   []Choise
	cumSum  []float64
	totalWt float64
}

func NewWeightedPicker(c []Choise) (*WeightedPicker, error) {
	if len(c) == 0 {
		return nil, errors.New("список вариантов не может быть пустым")
	}

	items := make([]Choise, len(c))
	cumSum := make([]float64, len(c))
	var total float64

	for i, el := range c {
		if el.Rate <= 0 {
			return nil, errors.New("вес должен быть строго больше нуля")
		}
		total += el.Rate
		items[i] = el
		cumSum[i] = total
	}

	return &WeightedPicker{
		items:   items,
		cumSum:  cumSum,
		totalWt: total,
	}, nil
}

func (wp *WeightedPicker) Pick() models.EventType {
	// Генерируем случайное число от 0.0 до totalWt
	r := rand.Float64() * wp.totalWt

	// Ищем индекс первого элемента, чей накопленный вес больше r
	idx, _ := slices.BinarySearch(wp.cumSum, r)

	// На случай редкого попадания точно в верхнюю границу
	if idx >= len(wp.items) {
		idx = len(wp.items) - 1
	}

	return wp.items[idx].Item
}

func AddQuanity(t models.EventType) *int {
	if t == models.AddToCart || t == models.Purchase {
		rt := (rand.IntN(10) + 1)
		return &rt

	}
	return nil
}
func AddStockApdate(t models.EventType) *int {
	if t == models.StockUpdated {
		rt := (rand.IntN(30) + 1)
		return &rt
	}
	return nil
}
