package database

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"

	"orders-service/internal/model"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PgxPool struct {
	pool        *pgxpool.Pool
	ctx         context.Context
	ordersLimit int
}

// NewPgxPool создает новое соединение с пулом PostgreSQL
func NewPgxPool(ctx context.Context, connString string, ordersLimit int) (*PgxPool, error) {
	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		return nil, fmt.Errorf("failed to create pgxpool: %w", err)
	}
	pgxPool := &PgxPool{
		pool:        pool,
		ctx:         ctx,
		ordersLimit: ordersLimit,
	}
	return pgxPool, nil
}

// AggregateOrder сохраняет заказ и связанные сущности в БД
func (pgxp *PgxPool) AggregateOrder(order *model.Order) error {
	tx, err := pgxp.pool.Begin(pgxp.ctx)
	if err != nil {
		return fmt.Errorf("error starting transaction: %w", err)
	}
	defer tx.Rollback(pgxp.ctx)

	if err = pgxp.ordersInsert(tx, order); err != nil {
		log.Println("orders insertion error:", err)
		return err
	}

	if err = pgxp.deliveriesInsert(tx, order); err != nil {
		log.Println("delivery insertion error:", err)
		return err
	}

	if err = pgxp.paymentsInsert(tx, order); err != nil {
		log.Println("payment insertion error:", err)
		return err
	}

	if err = pgxp.itemsInsert(tx, order); err != nil {
		log.Println("items insertion error:", err)
		return err
	}

	if err = tx.Commit(pgxp.ctx); err != nil {
		return fmt.Errorf("error committing transaction: %w", err)
	}

	return nil
}

// ordersInsert вставляет запись о заказе в таблицу orders
func (pgxp *PgxPool) ordersInsert(tx pgx.Tx, order *model.Order) error {
	_, err := tx.Exec(
		pgxp.ctx,
		`INSERT INTO orders(
		order_uid, 
		track_number, 
		entry, locale, 
		internal_signature, 
		customer_id, 
		delivery_service, 
		shardkey, 
		sm_id, 
		date_created, 
		oof_shard
		) 
		VALUES 
		($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
		order.OrderUID,
		order.TrackNumber,
		order.Entry,
		order.Locale,
		order.InternalSignature,
		order.CustomerID,
		order.DeliveryService,
		order.Shardkey,
		order.SmID,
		order.DateCreated,
		order.OofShard,
	)
	return err
}

// deliveriesInsert вставляет запись о доставке в таблицу deliveries
func (pgxp *PgxPool) deliveriesInsert(tx pgx.Tx, order *model.Order) error {
	_, err := tx.Exec(
		pgxp.ctx,
		`INSERT INTO deliveries(
		order_uid, 
		name, 
		phone, 
		zip, 
		city, 
		address, 
		region, 
		email
		) 
		VALUES 
		($1, $2, $3, $4, $5, $6, $7, $8)`,
		order.OrderUID,
		order.Delivery.Name,
		order.Delivery.Phone,
		order.Delivery.Zip,
		order.Delivery.City,
		order.Delivery.Address,
		order.Delivery.Region,
		order.Delivery.Email,
	)
	return err
}

// paymentsInsert вставляет запись об оплате в таблицу payments
func (pgxp *PgxPool) paymentsInsert(tx pgx.Tx, order *model.Order) error {
	_, err := tx.Exec(
		pgxp.ctx,
		`INSERT INTO payments(
			order_uid,
			transaction,
			request_id,
			currency,
			provider,
			amount,
			payment_dt,
			bank,
			delivery_cost,
			goods_total,
			custom_fee
		) 
		VALUES 
		($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
		order.OrderUID,
		order.Payment.Transaction,
		order.Payment.RequestID,
		order.Payment.Currency,
		order.Payment.Provider,
		order.Payment.Amount,
		order.Payment.PaymentDt,
		order.Payment.Bank,
		order.Payment.DeliveryCost,
		order.Payment.GoodsTotal,
		order.Payment.CustomFee,
	)
	return err
}

// itemsInsert вставляет записи о товарах в таблицу items
func (pgxp *PgxPool) itemsInsert(tx pgx.Tx, order *model.Order) error {
	for _, Item := range order.Items {
		_, err := tx.Exec(
			pgxp.ctx,
			`INSERT INTO items(
				order_uid,
				chrt_id,
				track_number,
				price,
				rid,
				name,
				sale,
				size,
				total_price,
				nm_id,
				brand,
				status
			) 
			VALUES
			($1,$2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
			order.OrderUID,
			Item.ChrtID,
			Item.TrackNumber,
			Item.Price,
			Item.Rid,
			Item.Name,
			Item.Sale,
			Item.Size,
			Item.TotalPrice,
			Item.NmID,
			Item.Brand,
			Item.Status,
		)
		if err != nil {
			return err
		}
	}
	return nil
}

// ExecSQLFile выполняет SQL-скрипт для инициализации структуры БД
func (pgxp *PgxPool) ExecSQLFile(path string) error {
	content, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("ERROR: can't find init sql file: %v", err)
	}
	conn, err := pgxp.pool.Acquire(pgxp.ctx)
	if err != nil {
		return fmt.Errorf("ERROR: can't return connection from the Pool: %v", err)
	}
	defer conn.Release()
	sql := string(content)
	_, execErr := conn.Exec(context.Background(), sql)
	if execErr != nil {
		return fmt.Errorf("ERROR: can't run init script: %v", execErr)
	}
	log.Println("tables initialized successfully")
	return nil
}

// SetRunVarInt64 сохраняет переменную выполнения (например, offset) в БД
func (pgxp *PgxPool) SetRunVarInt64(key string, value int64) error {
	_, err := pgxp.pool.Exec(pgxp.ctx,
		"INSERT INTO runtime_vars (key, value) VALUES ($1, $2) ON CONFLICT (key) DO UPDATE SET value=$2", key, value)
	if err != nil {
		log.Fatalf("ERROR upsert into runtime_vars %v", err)
	}
	return err
}

// GetRunVarInt64 получает переменную выполнения из БД
func (pgxp *PgxPool) GetRunVarInt64(key string) (int64, error) {
	row := pgxp.pool.QueryRow(pgxp.ctx, "SELECT value FROM runtime_vars WHERE key=$1", key)
	var int64Value int64
	err := row.Scan(&int64Value)
	if err != nil {
		return -1, err
	}
	return int64Value, nil
}

// GetOrderByID возвращает заказ по его UID из БД
func (pgxp *PgxPool) GetOrderByID(orderUID string) (*model.Order, error) {
	order := &model.Order{}

	row := pgxp.pool.QueryRow(
		pgxp.ctx,
		`SELECT orders.order_uid, 
		orders.track_number,
		orders.entry,
		orders.locale,
		orders.internal_signature,
		orders.customer_id,
		orders.delivery_service,
		orders.shardkey,
		orders.sm_id,
		orders.date_created,
		orders.oof_shard,
		deliveries.name,
		deliveries.phone,
		deliveries.zip,
		deliveries.city,
		deliveries.address,
		deliveries.region,
		deliveries.email,
		payments.transaction,
		payments.request_id,
		payments.currency,
		payments.provider,
		payments.amount,
		payments.payment_dt,
		payments.bank,
		payments.delivery_cost,
		payments.goods_total,
		payments.custom_fee
		FROM orders
		LEFT JOIN public.deliveries ON orders.order_uid = public.deliveries.order_uid
		LEFT JOIN public.payments ON orders.order_uid = public.payments.order_uid
		WHERE orders.order_uid = $1`,
		orderUID,
	)

	err := row.Scan(
		&order.OrderUID,
		&order.TrackNumber,
		&order.Entry,
		&order.Locale,
		&order.InternalSignature,
		&order.CustomerID,
		&order.DeliveryService,
		&order.Shardkey,
		&order.SmID,
		&order.DateCreated,
		&order.OofShard,
		&order.Delivery.Name,
		&order.Delivery.Phone,
		&order.Delivery.Zip,
		&order.Delivery.City,
		&order.Delivery.Address,
		&order.Delivery.Region,
		&order.Delivery.Email,
		&order.Payment.Transaction,
		&order.Payment.RequestID,
		&order.Payment.Currency,
		&order.Payment.Provider,
		&order.Payment.Amount,
		&order.Payment.PaymentDt,
		&order.Payment.Bank,
		&order.Payment.DeliveryCost,
		&order.Payment.GoodsTotal,
		&order.Payment.CustomFee)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			log.Println("unable to find order")
			return nil, err
		}
		log.Printf("error executing request: %v", err)
		return nil, err
	}

	rows, err := pgxp.pool.Query(
		pgxp.ctx,
		`SELECT items.chrt_id,
		items.track_number,
		items.price, items.rid,
		items.name,
		items.sale,
		items.size,
		items.total_price,
		items.nm_id,
		items.brand,
		items.status FROM items WHERE items.order_uid = $1`,
		orderUID,
	)

	if err != nil {
		log.Printf("error when executing a request to receive items: %v", err)
		return order, err
	}
	defer rows.Close()

	var items []model.ItemInfo
	for rows.Next() {
		item := model.ItemInfo{}
		err := rows.Scan(
			&item.ChrtID,
			&item.TrackNumber,
			&item.Price,
			&item.Rid,
			&item.Name,
			&item.Sale,
			&item.Size,
			&item.TotalPrice,
			&item.NmID,
			&item.Brand,
			&item.Status,
		)

		if err != nil {
			log.Printf("error while scanning item: %v", err)
			return order, err
		}
		items = append(items, item)
	}

	order.Items = items

	return order, nil
}

// GetAllOrders возвращает все заказы из БД (с лимитом)
func (pgxp *PgxPool) GetAllOrders() ([]*model.Order, error) {
	rows, err := pgxp.pool.Query(
		pgxp.ctx,
		`SELECT 
		o.order_uid, o.track_number, o.entry, o.locale, o.internal_signature, o.customer_id, 
		o.delivery_service, o.shardkey, o.sm_id, o.date_created, o.oof_shard, 
		d.name, d.phone, d.zip, d.city, d.address, d.region, d.email, 
		p.transaction, p.request_id, p.currency, p.provider, p.amount, p.payment_dt, 
		p.bank, p.delivery_cost, p.goods_total, p.custom_fee, 
		i.chrt_id, i.track_number, i.price, i.rid, i.name, i.sale, i.size, 
		i.total_price, i.nm_id, i.brand, i.status 
		FROM orders o
		LEFT JOIN public.deliveries d ON o.order_uid = d.order_uid 
		LEFT JOIN public.payments p ON o.order_uid = p.order_uid 
		LEFT JOIN public.items i ON o.order_uid = i.order_uid 
		ORDER BY o.date_created DESC LIMIT $1`,
		pgxp.ordersLimit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	ordersMap := make(map[string]*model.Order)
	orders := make([]*model.Order, 0, pgxp.ordersLimit)

	for rows.Next() {
		var order model.Order
		var item model.ItemInfo

		err = rows.Scan(
			&order.OrderUID, &order.TrackNumber, &order.Entry, &order.Locale, &order.InternalSignature,
			&order.CustomerID, &order.DeliveryService, &order.Shardkey, &order.SmID, &order.DateCreated,
			&order.OofShard, &order.Delivery.Name, &order.Delivery.Phone, &order.Delivery.Zip,
			&order.Delivery.City, &order.Delivery.Address, &order.Delivery.Region, &order.Delivery.Email,
			&order.Payment.Transaction, &order.Payment.RequestID, &order.Payment.Currency, &order.Payment.Provider,
			&order.Payment.Amount, &order.Payment.PaymentDt, &order.Payment.Bank, &order.Payment.DeliveryCost,
			&order.Payment.GoodsTotal, &order.Payment.CustomFee, &item.ChrtID, &item.TrackNumber,
			&item.Price, &item.Rid, &item.Name, &item.Sale, &item.Size, &item.TotalPrice,
			&item.NmID, &item.Brand, &item.Status,
		)
		if err != nil {
			log.Printf("error scanning row: %v", err)
			continue
		}

		if existingOrder, ok := ordersMap[order.OrderUID]; ok {
			existingOrder.Items = append(existingOrder.Items, item)
		} else {
			order.Items = []model.ItemInfo{item}
			ordersMap[order.OrderUID] = &order
			orders = append(orders, &order)
		}
	}

	if err = rows.Err(); err != nil {
		return nil, err
	}

	return orders, nil
}

// ConnPoolClose закрывает пул соединений с БД
func (pgxp *PgxPool) ConnPoolClose() {
	if pgxp.pool != nil {
		log.Println("Closing pool connection...")
		pgxp.pool.Close()
	}
}
