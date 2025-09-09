package storage

import (
	"CryptoAnalysisSystem/crypto/kranenAPI/models"
	"context"
	"fmt"
	"github.com/go-redis/redis/v8"
)

func Init(config models.Config) (*redis.Client, error) {
	var rdb *redis.Client
	rdb = redis.NewClient(&redis.Options{
		Addr:     config.RedisAddress,
		Password: config.RedisPassword,
		DB:       config.RedisDB,
	})

	_, err := rdb.Ping(context.Background()).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to connect to Redis: %v", err)
	}
	return rdb, nil
}
