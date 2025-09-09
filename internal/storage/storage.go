package storage

import (
	"CryptoAnalysisSystem/auth/gen/go"
	cfg "CryptoAnalysisSystem/config"
	"context"
	"database/sql"
	"errors"
	"fmt"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	_ "github.com/lib/pq"
	"log"
	"strings"
)

var (
	ErrUserNotFound      = errors.New("user not found")
	ErrUserAlreadyExists = errors.New("user already exists")
)

type Storage struct {
	db         *sql.DB
	authClient _go.AuthClient
}

func New(c cfg.DatabaseCfg) (*Storage, error) {
	const op = "storage.connection"
	connStr := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable", c.Host, c.Port, c.User, c.Password, c.DBName)
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}

	if err = db.Ping(); err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	log.Println("Connection is ready")
	s := &Storage{
		db: db,
	}

	if err = runMigrations(db); err != nil {
		return &Storage{}, fmt.Errorf("failed to make migrations: %w", err)
	}
	return s, nil
}

func (s *Storage) AddToken(ctx context.Context, userID int64, symbol string) error {
	const op = "storage.AddTokenForUser"

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("%s: begin transaction: %w", op, err)
	}
	defer tx.Rollback()

	// 1. Добавляем токен в общую таблицу (если его нет)
	var tokenID int
	err = tx.QueryRowContext(ctx, `
		INSERT INTO crypto.tokens (token_name) 
		VALUES ($1)
		ON CONFLICT (token_name) DO UPDATE SET token_name = EXCLUDED.token_name
		RETURNING id`,
		strings.ToUpper(symbol)).Scan(&tokenID)

	if err != nil {
		return fmt.Errorf("%s: insert token: %w", op, err)
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO crypto.user_crypto (user_id, crypto_id)
		VALUES ($1, $2)
		ON CONFLICT (user_id, crypto_id) DO NOTHING`,
		userID, tokenID)

	if err != nil {
		if strings.Contains(err.Error(), "violates foreign key constraint") {
			return fmt.Errorf("%s: %w", op, ErrUserNotFound)
		}
		return fmt.Errorf("%s: insert user-token relation: %w", op, err)
	}

	if err = tx.Commit(); err != nil {
		return fmt.Errorf("%s: commit transaction: %w", op, err)
	}

	return nil
}

// Удаляет связь пользователя с токеном (но не сам токен из общего списка)
func (s *Storage) DeleteToken(ctx context.Context, userID int64, symbol string) error {
	const op = "storage.DeleteTokenForUser"

	_, err := s.db.ExecContext(ctx, `
		DELETE FROM crypto.user_crypto
		WHERE user_id = $1 AND crypto_id = (
			SELECT id FROM crypto.tokens WHERE token_name = $2
		)`,
		userID, strings.ToUpper(symbol))

	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	return nil
}

func (s *Storage) GetTokenForUserId(ctx context.Context, userId int64) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
        SELECT t.token_name 
        FROM crypto.tokens t
        JOIN crypto.user_crypto uc ON t.id = uc.crypto_id
        WHERE uc.user_id = $1`, userId)
	if err != nil {
		return nil, fmt.Errorf("failed to get user tokens: %w", err)
	}
	defer rows.Close()

	var userTokens []string
	for rows.Next() {
		var tokenName string
		if err := rows.Scan(&tokenName); err != nil {
			log.Println("krakenAPI.storage: failed to scan token name", "error", err)
			continue
		}
		userTokens = append(userTokens, tokenName)
	}

	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to process tokens: %w", err)
	}
	return userTokens, nil
}
