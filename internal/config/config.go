package config

import (
	"log"
	"os"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
)

type Config struct {
	PostgresConfig PostgresConfig
	CacheConfig    CacheConfig
	KafkaKonfig    KafkaConfig
	ServerConfig   ServerConfig
}

type PostgresConfig struct {
	SQLInitPath string
	Host        string
	Port        string
	Name        string
	User        string
	Password    string
	OrdersLimit int
}

type CacheConfig struct {
	CacheSize int
}

type KafkaConfig struct {
	KafkaBrokers []string
	KafkaTopic   string
}

type ServerConfig struct {
	StaticFilesPath string
	ServerHost      string
	ServerPort      string
}

// LoadConfig загружает конфигурацию приложения из переменных окружения и .env файла
func LoadConfig() *Config {
	err := godotenv.Load()
	if err != nil {
		log.Fatal("Error loading .env file")
	}

	OrdersLimit, err := strconv.Atoi(os.Getenv("ORDERS_LIMIT"))
	if err != nil {
		OrdersLimit = 1000
	}

	CacheSize, err := strconv.Atoi(os.Getenv("CACHE_SIZE"))
	if err != nil {
		CacheSize = 1000
	}

	brokersStr := os.Getenv("KAFKA_BROKERS")
	if brokersStr == "" {
		brokersStr = "localhost:9092"
	}
	brokers := strings.Split(brokersStr, ",")

	topic := os.Getenv("KAFKA_TOPIC")
	if topic == "" {
		topic = "orders-topic"
	}

	return &Config{
		PostgresConfig{
			SQLInitPath: os.Getenv("SQL_INIT_PATH"),
			Host:        os.Getenv("PG_HOST"),
			Port:        os.Getenv("PG_PORT"),
			Name:        os.Getenv("PG_NAME"),
			User:        os.Getenv("PG_USER"),
			Password:    os.Getenv("PG_PASSWORD"),
			OrdersLimit: OrdersLimit,
		},
		CacheConfig{
			CacheSize: CacheSize,
		},
		KafkaConfig{
			KafkaBrokers: brokers,
			KafkaTopic:   topic,
		},
		ServerConfig{
			StaticFilesPath: os.Getenv("STATIC_FILE_PATH"),
			ServerHost:      os.Getenv("SERVER_HOST"),
			ServerPort:      os.Getenv("SERVER_PORT"),
		},
	}
}
