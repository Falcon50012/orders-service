package consumer

import (
	"context"
	"log"

	"github.com/segmentio/kafka-go"
)

type KafkaClient struct {
	Reader         *kafka.Reader
	Ctx            context.Context
	onOffsetUpdate func(int64)
}

// NewKafkaClient создает клиента для чтения сообщений из Kafka
func NewKafkaClient(ctx context.Context, cfg kafka.ReaderConfig, onOffsetUpdate func(int64)) *KafkaClient {
	return &KafkaClient{
		Reader:         kafka.NewReader(cfg),
		Ctx:            ctx,
		onOffsetUpdate: onOffsetUpdate,
	}
}

// consume читает одно сообщение из Kafka
func (kc *KafkaClient) consume() (*kafka.Message, error) {
	msg, err := kc.Reader.ReadMessage(kc.Ctx)
	if err != nil {
		return nil, err
	}
	return &msg, nil
}

// Subscribe запускает цикл чтения сообщений из Kafka и обработки их через msgReader
func (kc *KafkaClient) Subscribe(msgReader func(context.Context, *kafka.Message) int64) {
loop:
	for {
		select {
		case <-kc.Ctx.Done():
			log.Println("Closing Kafka reader...")
			err := kc.Reader.Close()
			if err != nil {
				log.Println("kafka reader close error:", err)
			}
			break loop
		default:
			msg, err := kc.consume()
			if err == nil {
				offset := msgReader(kc.Ctx, msg)

				if kc.onOffsetUpdate != nil {
					kc.onOffsetUpdate(offset)
				}
			}
		}
	}
}
