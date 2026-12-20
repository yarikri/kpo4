package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"market/internal/shared"
	"net/http"
	"strconv"
	"strings"
)

type order struct {
	ID          int64  `json:"id"`
	UserID      string `json:"user_id"`
	Amount      int64  `json:"amount"`
	Description string `json:"description"`
	Status      string `json:"status"`
}

type service struct{ db *sql.DB }

func main() {
	db := shared.Open(`CREATE TABLE IF NOT EXISTS orders(
 id bigserial PRIMARY KEY,user_id text NOT NULL,amount bigint NOT NULL CHECK(amount>0),
 description text NOT NULL,status text NOT NULL DEFAULT 'NEW' CHECK(status IN ('NEW','FINISHED','CANCELED')))`)
	s := service{db}
	go shared.RunBroker(db, shared.Results, shared.Requests, s.finish)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", s.create)
	mux.HandleFunc("GET /orders", s.list)
	mux.HandleFunc("GET /orders/{id}", s.get)
	shared.Serve(mux)
}

func (s service) create(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Amount      int64  `json:"amount"`
		Description string `json:"description"`
	}
	if !shared.Decode(w, r, &input) || input.Amount <= 0 || strings.TrimSpace(input.Description) == "" {
		shared.Fail(w, 400, "Нужны положительная сумма в копейках и описание")
		return
	}
	item := order{UserID: r.Header.Get("X-User-Id"), Amount: input.Amount, Description: input.Description, Status: "NEW"}
	tx, err := s.db.BeginTx(r.Context(), nil)
	if err != nil {
		shared.DBError(w, err)
		return
	}
	defer tx.Rollback()
	err = tx.QueryRow("INSERT INTO orders(user_id,amount,description) VALUES ($1,$2,$3) RETURNING id", item.UserID, item.Amount, item.Description).Scan(&item.ID)
	if err == nil {
		err = shared.Enqueue(tx, shared.Payment{OrderID: item.ID, UserID: item.UserID, Amount: item.Amount})
	}
	if err == nil {
		err = tx.Commit()
	}
	if err != nil {
		shared.DBError(w, err)
		return
	}
	shared.JSON(w, 201, item)
}

func (s service) finish(body []byte) error {
	var result shared.Result
	if err := json.Unmarshal(body, &result); err != nil {
		return err
	}
	status := "CANCELED"
	if result.Success {
		status = "FINISHED"
	}
	_, err := s.db.Exec("UPDATE orders SET status=$1 WHERE id=$2 AND status='NEW'", status, result.OrderID)
	return err
}

const selectOrders = "SELECT id,user_id,amount,description,status FROM orders WHERE user_id=$1"

func (s service) list(w http.ResponseWriter, r *http.Request) {
	rows, err := s.db.QueryContext(r.Context(), selectOrders+" ORDER BY id DESC", r.Header.Get("X-User-Id"))
	if err != nil {
		shared.DBError(w, err)
		return
	}
	defer rows.Close()
	items := []order{}
	for rows.Next() {
		var item order
		if err = rows.Scan(&item.ID, &item.UserID, &item.Amount, &item.Description, &item.Status); err != nil {
			shared.DBError(w, err)
			return
		}
		items = append(items, item)
	}
	if err = rows.Err(); err != nil {
		shared.DBError(w, err)
		return
	}
	shared.JSON(w, 200, items)
}

func (s service) get(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		shared.Fail(w, 400, "Некорректный ID")
		return
	}
	var item order
	err = s.db.QueryRowContext(r.Context(), selectOrders+" AND id=$2", r.Header.Get("X-User-Id"), id).Scan(&item.ID, &item.UserID, &item.Amount, &item.Description, &item.Status)
	if errors.Is(err, sql.ErrNoRows) {
		shared.Fail(w, 404, "Заказ не найден")
		return
	}
	if err != nil {
		shared.DBError(w, err)
		return
	}
	shared.JSON(w, 200, item)
}
