package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"orders-service/internal/model"
	"orders-service/internal/repositories"

	"github.com/segmentio/kafka-go"
)

type Processing struct {
	DB  repositories.Repo
	LRU repositories.Repo
}

// MsgReader обрабатывает входящее сообщение Kafka, десериализует заказ и сохраняет его в БД и кэш
func (p *Processing) MsgReader(ctx context.Context, msg *kafka.Message) int64 {
	fmt.Printf("\nMESSAGE OFFSET: %d\nMESSAGE: %s", msg.Offset, string(msg.Value))
	var newOrder *model.Order
	err := json.Unmarshal(msg.Value, &newOrder)
	if err != nil {
		log.Println("json unmarshalling error:", err)
		return msg.Offset
	}

	err = p.DB.AggregateOrder(newOrder)
	if err != nil {
		log.Println("save to db error:", err)
	}

	err = p.LRU.AggregateOrder(newOrder)
	if err != nil {
		log.Println("save to cache error:", err)
	}

	return msg.Offset
}

// GetOrderByID возвращает заказ по UID, сначала из кэша, затем из БД
func (p *Processing) GetOrderByID(orderUid string) (*model.Order, error) {
	order, err := p.LRU.GetOrderByID(orderUid)
	if err == nil {
		return order, err
	}

	order, err = p.DB.GetOrderByID(orderUid)
	if err != nil {
		return order, err
	}

	p.LRU.AggregateOrder(order)

	return order, err
}
