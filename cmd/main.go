package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"orders-service/internal/config"
	cache "orders-service/internal/repositories/cache"
	"orders-service/internal/repositories/database"
	"orders-service/internal/services/consumer"
	"orders-service/internal/services/server"

	"github.com/segmentio/kafka-go"
)

func main() {
	log.Println("Running service")

	// Загрузка конфигурации
	appConfig := config.LoadConfig()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Формирование строки подключения к БД
	dsn := fmt.Sprintf(
		"postgres://%s:%s@%s:%s/%s",
		appConfig.PostgresConfig.User,
		appConfig.PostgresConfig.Password,
		appConfig.PostgresConfig.Host,
		appConfig.PostgresConfig.Port,
		appConfig.PostgresConfig.Name,
	)
	// Инициализация пула соединений с БД
	DB, err := database.NewPgxPool(ctx, dsn, appConfig.PostgresConfig.OrdersLimit)
	if err != nil {
		log.Fatalf("ERROR: %V", err)
	}
	defer DB.ConnPoolClose()

	// Инициализация структуры таблиц
	err = DB.ExecSQLFile(appConfig.PostgresConfig.SQLInitPath)
	if err != nil {
		log.Fatalf("Error creating tables: %v", err)
	}

	// Инициализация кэша заказов
	LRU, err := cache.NewOrdersCache(appConfig.CacheConfig.CacheSize)
	if err != nil {
		return
	}

	procs := &consumer.Processing{
		DB:  DB,
		LRU: LRU,
	}

	// Восстановление заказов из БД в кэш
	orders, err := DB.GetAllOrders()
	if err != nil {
		log.Fatalf("extract orders from db error: %v", err)
	}

	for _, o := range orders {
		LRU.AggregateOrder(o)
	}

	restoredOrders := LRU.RestoredToCacheOrders()
	for i, rO := range restoredOrders {
		fmt.Printf("RESTORED CACHE\n#: %d ORDER: %v\n", i, rO)
	}

	// Инициализация клиента Kafka
	kafkaClient := consumer.NewKafkaClient(ctx, kafka.ReaderConfig{
		Brokers: appConfig.KafkaKonfig.KafkaBrokers,
		Topic:   appConfig.KafkaKonfig.KafkaTopic,
	}, func(i int64) {
		DB.SetRunVarInt64("last_offset", i)
	})

	// Восстановление последнего offset из БД
	lastOffset, err := DB.GetRunVarInt64("last_offset")
	if err == nil {
		kafkaClient.Reader.SetOffset(lastOffset + 1)
	} else {
		log.Printf("Warning: could not get last_offset: %v", err)
	}

	// Запуск подписки на сообщения Kafka
	go kafkaClient.Subscribe(procs.MsgReader)

	// Запуск HTTP сервера
	server := server.NewServer(
		ctx,
		appConfig.ServerConfig.StaticFilesPath,
		appConfig.ServerConfig.ServerHost+":"+appConfig.ServerConfig.ServerPort,
		procs,
	)

	// Обработка сигналов завершения
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-stop
		log.Println("Shutting down service...")
		cancel()
		server.Shutdown()
	}()

	server.Run()
}
