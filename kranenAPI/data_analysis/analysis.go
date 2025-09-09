package data_analysis

import (
	"CryptoAnalysisSystem/crypto/kranenAPI/models"
	"context"
	"encoding/json"
	"fmt"
	"github.com/go-redis/redis/v8"
	"log"
	"math"
	"time"
)

const (
	analysisKeyPrefix = "crypto:analysis:"
)

type AnalysisResult struct {
	MaxVolumeUp   VolumeResult `json:"max_volume_up"`
	MaxVolumeDown VolumeResult `json:"max_volume_down"`
	MaxPriceUp    PriceResult  `json:"max_price_up"`
	MaxPriceDown  PriceResult  `json:"max_price_down"`
}

type VolumeResult struct {
	Volume float64 `json:"volume"`
	Time   int64   `json:"time"` // unix timestamp
}

type PriceResult struct {
	Price float64 `json:"price"`
	Time  int64   `json:"time"` // unix timestamp
}

func InitAnalysis(rdb *redis.Client, symbol string, data []models.OHLCData) error {
	ctx := context.Background()
	key := analysisKeyPrefix + symbol

	result := AnalysisResult{
		MaxVolumeUp:   VolumeResult{Volume: 0},
		MaxVolumeDown: VolumeResult{Volume: 0},
		MaxPriceUp:    PriceResult{Price: -math.MaxFloat64},
		MaxPriceDown:  PriceResult{Price: math.MaxFloat64},
	}

	for _, val := range data {
		if val.Close-val.Open >= 0 {
			if result.MaxVolumeUp.Volume < val.Volume {
				result.MaxVolumeUp.Volume = val.Volume
				result.MaxVolumeUp.Time = val.Time
			}
			if result.MaxPriceUp.Price < val.Close-val.Open {
				result.MaxPriceUp.Price = val.Close - val.Open
				result.MaxPriceUp.Time = val.Time
			}
		} else { // Анализ для падения цены
			if result.MaxVolumeDown.Volume < val.Volume {
				result.MaxVolumeDown.Volume = val.Volume
				result.MaxVolumeDown.Time = val.Time
			}
			if result.MaxPriceDown.Price > val.Close-val.Open {
				result.MaxPriceDown.Price = val.Close - val.Open
				result.MaxPriceDown.Time = val.Time
			}
		}
	}

	// Сохраняем в Redis
	jsonData, err := json.Marshal(result)
	if err != nil {
		return err
	}

	return rdb.Set(ctx, key, jsonData, 0).Err()
}

func AnalysisAll(rdb *redis.Client, symbol string, data []models.OHLCData) ([]string, *models.OHLCData, error) {
	ctx := context.Background()
	key := analysisKeyPrefix + symbol
	results := make([]string, 0)

	jsonData, err := rdb.Get(ctx, key).Result()
	if err != nil && err != redis.Nil {
		return nil, nil, err
	}

	var current AnalysisResult
	if jsonData != "" {
		if err := json.Unmarshal([]byte(jsonData), &current); err != nil {
			return nil, nil, err
		}
	} else {
		//if init wasn't
		if err := InitAnalysis(rdb, symbol, data); err != nil {
			return nil, nil, err
		}
		return AnalysisAll(rdb, symbol, data)
	}

	tNow := time.Now().Add(-12 * time.Hour).Unix()
	if current.MaxVolumeUp.Time < tNow || current.MaxVolumeDown.Time < tNow ||
		current.MaxPriceUp.Time < tNow || current.MaxPriceDown.Time < tNow {
		if err := InitAnalysis(rdb, symbol, data); err != nil {
			return nil, nil, err
		}
		return AnalysisAll(rdb, symbol, data)
	}

	last := data[len(data)-1]
	updated := false

	// Проверяем последнюю запись на новые экстремумы
	if last.Close-last.Open > 0 { // Рост цены
		if current.MaxPriceUp.Price < last.Close-last.Open {
			current.MaxPriceUp.Price = last.Close - last.Open
			current.MaxPriceUp.Time = last.Time
			results = append(results, models.PriceUp)
			updated = true
		}
		if current.MaxVolumeUp.Volume < last.Volume {
			current.MaxVolumeUp.Volume = last.Volume
			current.MaxVolumeUp.Time = last.Time
			results = append(results, models.VolumeUp)
			updated = true
		}
	} else { // Падение цены
		if current.MaxPriceDown.Price > last.Close-last.Open {
			current.MaxPriceDown.Price = last.Close - last.Open
			current.MaxPriceDown.Time = last.Time
			results = append(results, models.PriceDown)
			updated = true
		}
		if current.MaxVolumeDown.Volume < last.Volume {
			current.MaxVolumeDown.Volume = last.Volume
			current.MaxVolumeDown.Time = last.Time
			results = append(results, models.VolumeDown)
			updated = true
		}
	}

	// Если были обновления, сохраняем в Redis
	if updated {
		jsonData, err := json.Marshal(current)
		if err != nil {
			return nil, nil, err
		}
		if err := rdb.Set(ctx, key, jsonData, 0).Err(); err != nil {
			return nil, nil, err
		}
	}

	if len(results) == 0 {
		return results, nil, nil
	}
	return results, &last, nil
}

func AnalysisRun(ctx context.Context, rdb *redis.Client, symbol string, data []models.OHLCData) error {
	changes, lastCandle, err := AnalysisAll(rdb, symbol, data)
	if err != nil {
		return fmt.Errorf("analysis failed for %s: %w", symbol, err)
	}

	resultKey := "crypto:results:" + symbol
	if lastCandle == nil {
		log.Printf("token %s wasn't changed", symbol)
		return nil
	}
	// Preparing
	result := map[string]interface{}{
		"last_update":  time.Now().Unix(),
		"last_price":   lastCandle.Close,
		"last_volume":  lastCandle.Volume,
		"changes":      changes,
		"price_change": lastCandle.Close - data[0].Close,
	}

	jsonData, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("failed to marshal result for %s: %w", symbol, err)
	}
	log.Printf("data updated: %s\ndata: %v", symbol, result)
	err = rdb.Set(ctx, resultKey, jsonData, 24*time.Hour).Err()
	if err != nil {
		return fmt.Errorf("failed to save results for %s: %w", symbol, err)
	}

	if len(changes) > 0 {
		log.Printf("Detected changes for %s: %v", symbol, changes)
	}
	return nil
}
