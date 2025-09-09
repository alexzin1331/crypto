package storage

import (
	"CryptoAnalysisSystem/crypto/kranenAPI/get_data"
	"CryptoAnalysisSystem/crypto/kranenAPI/models"
	"context"
	"encoding/json"
	"fmt"
	"github.com/go-redis/redis/v8"
	"log"
	"time"
)

/*
redis:
%s = symbol, not pair
`crypto:%shistory`:
{ []models.PriceVolumeData }

`crypto:results:%s`:
{ resultKey := "crypto:results:" + symbol
	result := map[string]interface{}{
		"last_update":  time.Now().Unix(),
		"last_price":   lastCandle.Close,
		"last_volume":  lastCandle.Volume,
		"changes":      changes, changes: []string{PriceUp, PriceDown...}
		"price_change": lastCandle.Close - data[0].Close,
	}
}
`crypto:analysis:%s`:
{ type AnalysisResult struct {
	MaxVolumeUp   VolumeResult `json:"max_volume_up"`
	MaxVolumeDown VolumeResult `json:"max_volume_down"`
	MaxPriceUp    PriceResult  `json:"max_price_up"`
	MaxPriceDown  PriceResult  `json:"max_price_down"`
} }

*/

func InitCrypto(ctx context.Context, config models.Config, rdb *redis.Client) error {
	for _, crypto := range config.Cryptocurrencies {
		pair := fmt.Sprintf("%sUSD", crypto) // Assuming trading against USD
		interval := 1                        // 1 minute intervals !!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!

		ohlcData, err := get_data.GetOHLCData(pair, interval)
		if err != nil {
			log.Printf("Failed to get OHLC data for %s: %v", crypto, err)
			continue
		}

		// Store in Redis
		key := fmt.Sprintf("crypto:%s:history", crypto)
		jsonData, err := json.Marshal(ohlcData)
		if err != nil {
			log.Printf("Failed to marshal data for %s: %v", crypto, err)
			continue
		}

		err = rdb.Set(ctx, key, jsonData, 0).Err()
		if err != nil {
			log.Printf("Failed to store data for %s in Redis: %v", crypto, err)
			continue
		}

		log.Printf("Successfully stored %d data points for %s", len(ohlcData), crypto)
	}

	return nil
}

// UpdateInfo fetches the latest data and updates Redis
func UpdateInfo(ctx context.Context, config models.Config, rdb *redis.Client) error {
	for _, crypto := range config.Cryptocurrencies {
		pair := fmt.Sprintf("%sUSD", crypto)
		interval := 1 // 1 minute interval for latest data

		ohlcData, err := get_data.GetOHLCData(pair, interval)
		if err != nil {
			log.Printf("Failed to get OHLC data for %s: %v", crypto, err)
			continue
		}

		if len(ohlcData) == 0 {
			log.Printf("No new data available for %s", crypto)
			continue
		}

		latestEntry := ohlcData[len(ohlcData)-1]

		// Get existing data from Redis
		key := fmt.Sprintf("crypto:%s:history", crypto)
		jsonData, err := rdb.Get(ctx, key).Result()
		if err != nil && err != redis.Nil {
			log.Printf("Failed to get existing data for %s: %v", crypto, err)
			continue
		}

		var existingData []models.OHLCData
		if jsonData != "" {
			if err := json.Unmarshal([]byte(jsonData), &existingData); err != nil {
				log.Printf("Failed to unmarshal existing data for %s: %v", crypto, err)
				continue
			}
		}

		// Update the data
		existingData = append(existingData, latestEntry)

		// Keep only the last 12 hours of data (720 minutes)
		if len(existingData) > 720 {
			existingData = existingData[len(existingData)-720:]
		}
		// Store updated data back in Redis
		updatedJson, err := json.Marshal(existingData)
		if err != nil {
			log.Printf("Failed to marshal updated data for %s: %v", crypto, err)
			continue
		}

		err = rdb.Set(ctx, key, updatedJson, 0).Err()
		if err != nil {
			log.Printf("Failed to update data for %s in Redis: %v", crypto, err)
			continue
		}

		log.Printf("Successfully updated data for %s", crypto)
	}

	return nil
}

func GetInfoFromToken(ctx context.Context, symbol string, rdb *redis.Client) ([]models.OHLCData, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	key := fmt.Sprintf("crypto:%s:history", symbol)
	jsonData, err := rdb.Get(ctx, key).Result()
	if err != nil {
		if err == redis.Nil {
			return nil, fmt.Errorf("no data found for symbol %s", symbol)
		}
		return nil, fmt.Errorf("failed to get data from Redis: %w", err)
	}

	var ohlcData []models.OHLCData
	if err := json.Unmarshal([]byte(jsonData), &ohlcData); err != nil {
		return nil, fmt.Errorf("failed to unmarshal OHLC data: %w", err)
	}

	if len(ohlcData) == 0 {
		return nil, fmt.Errorf("empty data set for symbol %s", symbol)
	}

	for i, item := range ohlcData {
		if item.Time == 0 || item.Close == 0 {
			return nil, fmt.Errorf("invalid data at index %d for symbol %s", i, symbol)
		}
	}

	return ohlcData, nil
}
