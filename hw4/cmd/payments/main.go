package main

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"

	"market/internal/shared"
)

const schema = `CREATE TABLE IF NOT EXISTS accounts(
 user_id text PRIMARY KEY, balance bigint NOT NULL DEFAULT 0 CHECK(balance>=0));
 CREATE TABLE IF NOT EXISTS inbox(
 order_id bigint PRIMARY KEY, user_id text NOT NULL, amount bigint NOT NULL CHECK(amount>0));`

type service struct{ db *sql.DB }

func main() {
	db := shared.Open(schema)
	s := service{db}
	go shared.RunBroker(db, shared.Requests, shared.Results, s.pay)
	mux := http.NewServeMux()
	mux.HandleFunc("POST /accounts", s.create)
	mux.HandleFunc("GET /accounts/balance", s.balance)
	mux.HandleFunc("POST /accounts/top-up", s.topUp)
	shared.Serve(mux)
}

func (s service) create(w http.ResponseWriter, r *http.Request) {
	user := r.Header.Get("X-User-Id")
	var balance int64
	err := s.db.QueryRowContext(r.Context(), "INSERT INTO accounts(user_id) VALUES ($1) ON CONFLICT DO NOTHING RETURNING balance", user).Scan(&balance)
	if errors.Is(err, sql.ErrNoRows) {
		shared.Fail(w, 409, "Счёт уже существует")
		return
	}
	if err != nil {
		shared.DBError(w, err)
		return
	}
	shared.JSON(w, 201, map[string]int64{"balance": balance})
}

func (s service) balance(w http.ResponseWriter, r *http.Request) {
	var balance int64
	err := s.db.QueryRowContext(r.Context(), "SELECT balance FROM accounts WHERE user_id=$1", r.Header.Get("X-User-Id")).Scan(&balance)
	if errors.Is(err, sql.ErrNoRows) {
		shared.Fail(w, 404, "Счёт не найден")
		return
	}
	if err != nil {
		shared.DBError(w, err)
		return
	}
	shared.JSON(w, 200, map[string]int64{"balance": balance})
}

func (s service) topUp(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Amount int64 `json:"amount"`
	}
	if !shared.Decode(w, r, &input) || input.Amount <= 0 {
		shared.Fail(w, 400, "Сумма должна быть положительным целым числом копеек")
		return
	}
	var balance int64
	err := s.db.QueryRowContext(r.Context(), `UPDATE accounts SET balance=balance+$1
 WHERE user_id=$2 AND balance<=9223372036854775807-$1::bigint RETURNING balance`, input.Amount, r.Header.Get("X-User-Id")).Scan(&balance)
	if errors.Is(err, sql.ErrNoRows) {
		shared.Fail(w, 400, "Счёт отсутствует или превышен лимит баланса")
		return
	}
	if err != nil {
		shared.DBError(w, err)
		return
	}
	shared.JSON(w, 200, map[string]int64{"balance": balance})
}

func (s service) pay(body []byte) error {
	var payment shared.Payment
	if err := json.Unmarshal(body, &payment); err != nil {
		return err
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	inserted, err := tx.Exec(`INSERT INTO inbox(order_id,user_id,amount) VALUES ($1,$2,$3)
 ON CONFLICT (order_id) DO NOTHING`, payment.OrderID, payment.UserID, payment.Amount)
	if err != nil {
		return err
	}
	count, err := inserted.RowsAffected()
	if err != nil || count == 0 {
		return err
	}
	debit, err := tx.Exec(`UPDATE accounts SET balance=balance-$1
 WHERE user_id=$2 AND balance >= $1`, payment.Amount, payment.UserID)
	if err != nil {
		return err
	}
	count, err = debit.RowsAffected()
	if err != nil {
		return err
	}
	if err = shared.Enqueue(tx, shared.Result{OrderID: payment.OrderID, Success: count == 1}); err != nil {
		return err
	}
	return tx.Commit()
}
