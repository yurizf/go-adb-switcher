package messaging

import (
	"database/sql"
	"fmt"
	_ "github.com/lib/pq"
	"testing"
)

type DatabaseConfig struct {
	DBName   string
	Host     string
	Port     int
	User     string
	Password string
}

var config = DatabaseConfig{
	DBName:   "testw",
	Host:     "localhost",
	Port:     5432,
	User:     "name",
	Password: "password",
}

//db, err := sql.Open("postgres", "postgresql://name:password@postgres:5432/tests")

func TestScan(t *testing.T) {
	t.Logf("drivers %v", sql.Drivers())

	connStr := fmt.Sprintf("user=%s password=%s dbname=%s host=%s port=%d sslmode=disable",
		config.User, config.Password, config.DBName, config.Host, config.Port)
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	err = db.Ping()
	if err != nil {
		t.Fatal(err)
	}

	inserSQL := `
	INSERT INTO test (bi, dp, n, c20, vc20, b, t)
	VALUES ($1, $2, $3, $4, $5, $6, $7)`

	_, err = db.Exec(inserSQL,
		int64(999),
		float64(0.5),
	)

}
