package shared

import (
	"database/sql"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	_ "github.com/lib/pq"
)

func Open(schema string) *sql.DB {
	db, err := sql.Open("postgres", os.Getenv("DATABASE_URL"))
	if err != nil {
		log.Fatal(err)
	}
	if _, err = db.Exec(schema); err != nil {
		log.Fatal(err)
	}
	if _, err = db.Exec("CREATE TABLE IF NOT EXISTS outbox (id bigserial PRIMARY KEY, payload jsonb NOT NULL)"); err != nil {
		log.Fatal(err)
	}
	return db
}

func Serve(mux *http.ServeMux) {
	server := http.Server{Addr: ":8080", ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second}
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimSpace(r.Header.Get("X-User-Id"))
		if id == "" || len(id) > 128 {
			Fail(w, 400, "Укажите X-User-Id")
			return
		}
		r.Header.Set("X-User-Id", id)
		mux.ServeHTTP(w, r)
	})
	log.Fatal(server.ListenAndServe())
}

func Decode(w http.ResponseWriter, r *http.Request, dest any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
	d.DisallowUnknownFields()
	return d.Decode(dest) == nil && d.Decode(new(any)) == io.EOF
}

func JSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func Fail(w http.ResponseWriter, code int, message string) {
	JSON(w, code, map[string]string{"error": message})
}

func DBError(w http.ResponseWriter, err error) {
	log.Print(err)
	Fail(w, 503, "Не удалось выполнить операцию с базой данных")
}
