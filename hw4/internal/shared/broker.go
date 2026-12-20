package shared

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"os"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const Requests = "payment.requests"
const Results = "payment.results"

type Payment struct {
	OrderID int64  `json:"order_id"`
	UserID  string `json:"user_id"`
	Amount  int64  `json:"amount"`
}
type Result struct {
	OrderID int64 `json:"order_id"`
	Success bool  `json:"success"`
}

func Enqueue(tx *sql.Tx, event any) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = tx.Exec("INSERT INTO outbox(payload) VALUES ($1)", string(data))
	return err
}

func RunBroker(db *sql.DB, incoming, outgoing string, handle func([]byte) error) {
	for {
		err := session(db, incoming, outgoing, handle)
		log.Printf("RabbitMQ: %v, повтор через 2 секунды", err)
		time.Sleep(2 * time.Second)
	}
}

func session(db *sql.DB, incoming, outgoing string, handle func([]byte) error) error {
	conn, err := amqp.Dial(os.Getenv("AMQP_URL"))
	if err != nil {
		return err
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	for _, queue := range []string{incoming, outgoing} {
		if _, err = ch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
			return err
		}
	}
	if err = ch.Confirm(false); err != nil {
		return err
	}
	if err = ch.Qos(1, 0, false); err != nil {
		return err
	}
	messages, err := ch.Consume(incoming, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case msg, ok := <-messages:
			if !ok {
				return errors.New("канал доставки закрыт")
			}
			if err = handle(msg.Body); err != nil {
				return err
			}
			if err = msg.Ack(false); err != nil {
				return err
			}
		case <-ticker.C:
			if err = publishNext(db, ch, outgoing); err != nil {
				return err
			}
		}
	}
}

func publishNext(db *sql.DB, ch *amqp.Channel, queue string) error {
	var id int64
	var body []byte
	err := db.QueryRow("SELECT id,payload FROM outbox ORDER BY id LIMIT 1").Scan(&id, &body)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	confirm, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", queue, false, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent, ContentType: "application/json", Body: body,
	})
	if err != nil {
		return err
	}
	ok, err := confirm.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("публикация не подтверждена")
	}
	_, err = db.Exec("DELETE FROM outbox WHERE id=$1", id)
	return err
}
