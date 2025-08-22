package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/segmentio/kafka-go"
)

type Config struct {
	Brokers []string
	Topic   string
}

type Model struct {
	OrderUID    string `json:"order_uid"`
	TrackNumber string `json:"track_number"`
	Entry       string `json:"entry"`
	Delivery    struct {
		Name    string `json:"name"`
		Phone   string `json:"phone"`
		Zip     string `json:"zip"`
		City    string `json:"city"`
		Address string `json:"address"`
		Region  string `json:"region"`
		Email   string `json:"email"`
	} `json:"delivery"`
	Payment struct {
		Transaction  string `json:"transaction"`
		RequestID    string `json:"request_id"`
		Currency     string `json:"currency"`
		Provider     string `json:"provider"`
		Amount       int    `json:"amount"`
		PaymentDt    int    `json:"payment_dt"`
		Bank         string `json:"bank"`
		DeliveryCost int    `json:"delivery_cost"`
		GoodsTotal   int    `json:"goods_total"`
		CustomFee    int    `json:"custom_fee"`
	} `json:"payment"`
	Items []struct {
		ChrtID      int    `json:"chrt_id"`
		TrackNumber string `json:"track_number"`
		Price       int    `json:"price"`
		Rid         string `json:"rid"`
		Name        string `json:"name"`
		Sale        int    `json:"sale"`
		Size        string `json:"size"`
		TotalPrice  int    `json:"total_price"`
		NmID        int    `json:"nm_id"`
		Brand       string `json:"brand"`
		Status      int    `json:"status"`
	} `json:"items"`
	Locale            string    `json:"locale"`
	InternalSignature string    `json:"internal_signature"`
	CustomerID        string    `json:"customer_id"`
	DeliveryService   string    `json:"delivery_service"`
	Shardkey          string    `json:"shardkey"`
	SmID              int       `json:"sm_id"`
	DateCreated       time.Time `json:"date_created"`
	OofShard          string    `json:"oof_shard"`
}

func main() {
	config := Config{}

	config.Brokers = []string{"localhost:9092"}
	config.Topic = "orders-topic"

	fmt.Println("Sending messages...")

	go GenerateAndSendData(Config(config))

	select {}
}

func GenerateAndSendData(config Config) {
	for {
		modelData := generateRandomModelData()

		jsonData, err := json.Marshal(modelData)
		if err != nil {
			log.Printf("Error marshaling JSON: %v\n", err)
			continue
		}

		sendMessage(string(jsonData), config)

		time.Sleep(1 * time.Second)
	}
}

func generateRandomModelData() Model {
	return Model{
		OrderUID:        generateRandomString("order-", 8),
		TrackNumber:     generateRandomString("track-", 6),
		Entry:           generateRandomString("entry-", 4),
		DateCreated:     generateRandomDate(),
		Delivery:        generateRandomDelivery(),
		Payment:         generateRandomPayment(),
		Items:           generateRandomItems(3),
		Locale:          "en_US",
		CustomerID:      generateRandomString("customer-", 5),
		DeliveryService: generateRandomDeliveryService(),
		Shardkey:        generateRandomString("shard-", 5),
		SmID:            rand.Intn(10),
		OofShard:        generateRandomString("oof-", 3),
	}
}

func generateRandomString(prefix string, length int) string {
	const charset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	result := make([]byte, length)
	for i := range result {
		result[i] = charset[rand.Intn(len(charset))]
	}
	return prefix + string(result)
}

func generateRandomDate() time.Time {
	now := time.Now()
	delta := time.Duration(rand.Intn(30)) * 24 * time.Hour
	return now.Add(-delta)
}

func generateRandomDelivery() struct {
	Name    string `json:"name"`
	Phone   string `json:"phone"`
	Zip     string `json:"zip"`
	City    string `json:"city"`
	Address string `json:"address"`
	Region  string `json:"region"`
	Email   string `json:"email"`
} {
	return struct {
		Name    string `json:"name"`
		Phone   string `json:"phone"`
		Zip     string `json:"zip"`
		City    string `json:"city"`
		Address string `json:"address"`
		Region  string `json:"region"`
		Email   string `json:"email"`
	}{
		Name:    generateRandomString("Name", 6),
		Phone:   generateRandomString("123456789", 9),
		Zip:     generateRandomString("12345", 5),
		City:    generateRandomString("City", 5),
		Address: generateRandomString("Address", 8),
		Region:  generateRandomString("Region", 4),
		Email:   generateRandomString("email@", 8) + ".com",
	}
}

func generateRandomPayment() struct {
	Transaction  string `json:"transaction"`
	RequestID    string `json:"request_id"`
	Currency     string `json:"currency"`
	Provider     string `json:"provider"`
	Amount       int    `json:"amount"`
	PaymentDt    int    `json:"payment_dt"`
	Bank         string `json:"bank"`
	DeliveryCost int    `json:"delivery_cost"`
	GoodsTotal   int    `json:"goods_total"`
	CustomFee    int    `json:"custom_fee"`
} {
	return struct {
		Transaction  string `json:"transaction"`
		RequestID    string `json:"request_id"`
		Currency     string `json:"currency"`
		Provider     string `json:"provider"`
		Amount       int    `json:"amount"`
		PaymentDt    int    `json:"payment_dt"`
		Bank         string `json:"bank"`
		DeliveryCost int    `json:"delivery_cost"`
		GoodsTotal   int    `json:"goods_total"`
		CustomFee    int    `json:"custom_fee"`
	}{
		Transaction:  generateRandomString("txn-", 6),
		RequestID:    generateRandomString("req-", 6),
		Currency:     "USD",
		Provider:     "PayPal",
		Amount:       rand.Intn(1000),
		PaymentDt:    int(time.Now().Unix()),
		Bank:         generateRandomString("Bank", 4),
		DeliveryCost: rand.Intn(50),
		GoodsTotal:   rand.Intn(500),
		CustomFee:    rand.Intn(20),
	}
}

func generateRandomItems(count int) []struct {
	ChrtID      int    `json:"chrt_id"`
	TrackNumber string `json:"track_number"`
	Price       int    `json:"price"`
	Rid         string `json:"rid"`
	Name        string `json:"name"`
	Sale        int    `json:"sale"`
	Size        string `json:"size"`
	TotalPrice  int    `json:"total_price"`
	NmID        int    `json:"nm_id"`
	Brand       string `json:"brand"`
	Status      int    `json:"status"`
} {
	var items []struct {
		ChrtID      int    `json:"chrt_id"`
		TrackNumber string `json:"track_number"`
		Price       int    `json:"price"`
		Rid         string `json:"rid"`
		Name        string `json:"name"`
		Sale        int    `json:"sale"`
		Size        string `json:"size"`
		TotalPrice  int    `json:"total_price"`
		NmID        int    `json:"nm_id"`
		Brand       string `json:"brand"`
		Status      int    `json:"status"`
	}

	for i := 0; i < count; i++ {
		item := struct {
			ChrtID      int    `json:"chrt_id"`
			TrackNumber string `json:"track_number"`
			Price       int    `json:"price"`
			Rid         string `json:"rid"`
			Name        string `json:"name"`
			Sale        int    `json:"sale"`
			Size        string `json:"size"`
			TotalPrice  int    `json:"total_price"`
			NmID        int    `json:"nm_id"`
			Brand       string `json:"brand"`
			Status      int    `json:"status"`
		}{
			ChrtID:      rand.Intn(100),
			TrackNumber: generateRandomString("track-", 6),
			Price:       rand.Intn(100),
			Rid:         generateRandomString("rid-", 6),
			Name:        generateRandomString("Item", 4),
			Sale:        rand.Intn(50),
			Size:        "M",
			TotalPrice:  rand.Intn(100),
			NmID:        rand.Intn(100),
			Brand:       generateRandomString("Brand", 4),
			Status:      1,
		}
		items = append(items, item)
	}

	return items
}

func generateRandomDeliveryService() string {
	deliveryServices := []string{"Express", "Standard", "Economy"}
	return deliveryServices[rand.Intn(len(deliveryServices))]
}

func sendMessage(msg string, config Config) {
	var (
		brokers []string
		topic   string
	)
	brokers = config.Brokers
	topic = config.Topic

	writer := kafka.NewWriter(kafka.WriterConfig{
		Brokers: brokers,
		Topic:   topic,
	})
	defer writer.Close()

	err := writer.WriteMessages(context.Background(), kafka.Message{
		Value: []byte(msg),
	})
	if err != nil {
		log.Fatal("Send error:", err)
	}
}
