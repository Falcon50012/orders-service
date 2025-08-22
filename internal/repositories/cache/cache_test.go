package cache

import (
	"testing"

	"orders-service/internal/model"
)

// Тестирует добавление заказа в кэш
func TestOrdersCache_AggregateOrder(t *testing.T) {
	cache, err := NewOrdersCache(10)
	if err != nil {
		t.Fatalf("failed to create cache: %v", err)
	}

	// Корректный заказ
	order := &model.Order{OrderUID: "valid-uid"}
	err = cache.AggregateOrder(order)
	if err != nil {
		t.Errorf("AggregateOrder(valid) error = %v, want nil", err)
	}

	// Некорректный заказ (nil)
	err = cache.AggregateOrder(nil)
	if err == nil {
		t.Errorf("AggregateOrder(nil) error = nil, want error")
	}
}

// Тестирует получение заказа по UID из кэша
func TestOrdersCache_GetOrderByID(t *testing.T) {
	cache, err := NewOrdersCache(10)
	if err != nil {
		t.Fatalf("failed to create cache: %v", err)
	}
	order := &model.Order{OrderUID: "valid-uid"}
	cache.AggregateOrder(order)

	// Корректный uid
	got, err := cache.GetOrderByID("valid-uid")
	if err != nil {
		t.Errorf("GetOrderByID(valid) error = %v, want nil", err)
	}
	if got == nil || got.OrderUID != "valid-uid" {
		t.Errorf("GetOrderByID(valid) = %v, want %v", got, order)
	}

	// Некорректный uid
	got, err = cache.GetOrderByID("not-exist")
	if err == nil {
		t.Errorf("GetOrderByID(not-exist) error = nil, want error")
	}
	if got != nil {
		t.Errorf("GetOrderByID(not-exist) = %v, want nil", got)
	}
}
