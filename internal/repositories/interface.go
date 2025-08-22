package repositories

import "orders-service/internal/model"

// Repo определяет интерфейс для работы с заказами
type Repo interface {
	AggregateOrder(order *model.Order) error
	GetOrderByID(orderUID string) (*model.Order, error)
}
