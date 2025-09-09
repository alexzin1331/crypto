package app

import (
	"CryptoAnalysisSystem/crypto/kranenAPI/data_analysis"
	"CryptoAnalysisSystem/crypto/kranenAPI/models"
	"CryptoAnalysisSystem/crypto/kranenAPI/storage"
	"context"
	"fmt"
	"github.com/go-redis/redis/v8"
	"github.com/robfig/cron/v3"
	"log"
	"time"
)

func Run(ctx context.Context, config models.Config, rdb *redis.Client) error {
	const op = "crypto.app.run"
	err := storage.InitCrypto(context.Background(), config, rdb)
	if err != nil {
		return fmt.Errorf("%s: error of init crypto: %w", op, err)
	}

	c := cron.New(cron.WithLogger(cron.DefaultLogger))
	_, err = c.AddFunc("@every 1m", func() {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second) // Даём 50 секунд на выполнение
		defer cancel()

		if err := storage.UpdateInfo(ctx, config, rdb); err != nil {
			log.Printf("%s: Update failed: %v", op, err)
		}
		for _, v := range config.Cryptocurrencies {
			token, err := storage.GetInfoFromToken(ctx, v, rdb)
			if err != nil {
				log.Printf("%s: GetInfoFromToken failed: %v", op, err)
			}
			if err = data_analysis.AnalysisRun(ctx, rdb, v, token); err != nil {
				log.Printf("%s: Update failed: %v", op, err)
			}
		}
	})
	if err != nil {
		return fmt.Errorf("%s: failed to schedule task: %w", op, err)
	}

	c.Start()
	/*sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	log.Println("Shutting down...")
	c.Stop()*/
	go func() {
		<-ctx.Done()
		log.Println("Shutting down cron...")
		c.Stop()
	}()
	return nil
}
