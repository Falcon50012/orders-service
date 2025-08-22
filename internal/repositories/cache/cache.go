package cache

import (
	"errors"
	"log"

	"orders-service/internal/model"

	lru "github.com/hashicorp/golang-lru/v2"
)

type OrdersCache struct {
	LRUCache *lru.Cache[string, *model.Order]
	Size     int
}

// NewOrdersCache создает новый LRU-кэш для заказов
func NewOrdersCache(size int) (*OrdersCache, error) {
	cache, err := lru.New[string, *model.Order](size)
	if err != nil {
		log.Printf("init cache %v : size (%d) error: %v", cache, size, err)
		return nil, err
	}
	return &OrdersCache{
		LRUCache: cache,
		Size:     size,
	}, nil
}

// AggregateOrder добавляет заказ в кэш
func (oc *OrdersCache) AggregateOrder(order *model.Order) error {
	if oc == nil {
		return errors.New("cache is not initialized")
	}

	if order == nil {
		return errors.New("order must be noy nil")
	}

	_ = oc.LRUCache.Add(order.OrderUID, order)
	return nil
}

// GetOrderByID возвращает заказ по его UID из кэша
func (oc *OrdersCache) GetOrderByID(orderUID string) (*model.Order, error) {
	order, ok := oc.LRUCache.Get(orderUID)
	if !ok {
		return nil, errors.New("key not found")
	}
	return order, nil
}

// GetAllOrders возвращает все заказы из кэша
func (oc *OrdersCache) GetAllOrders() ([]*model.Order, error) {
	return oc.LRUCache.Values(), nil
}

// RestoredToCacheOrders возвращает все заказы, восстановленные в кэш
func (oc *OrdersCache) RestoredToCacheOrders() []*model.Order {
	return oc.LRUCache.Values()
}
