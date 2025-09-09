package get_data

import (
	"CryptoAnalysisSystem/crypto/kranenAPI/models"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"log"
	"net/http"
	"strconv"
)

// KrakenOHLCResponse represents the response from Kraken's OHLC endpoint

// GetOHLCData result of this function is ohlc data of the definite token in last 12 hour
func GetOHLCData(pair string, interval int) ([]models.OHLCData, error) {
	url := fmt.Sprintf("https://api.kraken.com/0/public/OHLC?pair=%s&interval=%d", pair, interval)

	resp, err := http.Get(url)
	if err != nil {
		return nil, fmt.Errorf("HTTP request failed: %v", err)
	}
	defer resp.Body.Close()

	body, err := ioutil.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response body: %v", err)
	}

	var krakenResponse models.KrakenOHLCResponse
	if err := json.Unmarshal(body, &krakenResponse); err != nil {
		return nil, fmt.Errorf("failed to parse JSON response: %v", err)
	}

	if len(krakenResponse.Error) > 0 {
		return nil, fmt.Errorf("Kraken API error: %v", krakenResponse.Error)
	}

	// Extract OHLC data from the response
	var ohlcData []models.OHLCData
	for _, result := range krakenResponse.Result {
		if data, ok := result.([]interface{}); ok {
			for _, entry := range data {
				if e, ok := entry.([]interface{}); ok && len(e) >= 7 {
					time, m := InterfaceToIHCL(e)
					ohlc := models.OHLCData{
						Time:   time,
						Open:   m[0],
						High:   m[1],
						Low:    m[2],
						Close:  m[3],
						Volume: m[4],
					}
					ohlcData = append(ohlcData, ohlc)
				}
			}
		}
	}

	return ohlcData, nil
}

// InsertNewInfo fetches data for the last 12 hours and stores it in Redis

func InterfaceToIHCL(e []interface{}) (int64, [5]float64) {
	m := [5]float64{}
	time := int64(0)
	if timeVal, ok := e[0].(float64); ok {
		time = int64(timeVal)
	} else {
		log.Printf("Invalid time format for entry: %v", e[0])
		return 0, [5]float64{}
	}

	if open, ok := e[1].(float64); ok {
		m[0] = open
	} else if openStr, ok := e[1].(string); ok {
		// Если число пришло как строка (например, "104958.3")
		if open, err := strconv.ParseFloat(openStr, 64); err == nil {
			m[0] = open
		} else {
			log.Print("Invalid open format for entry: ", e[1])
			return 0, [5]float64{}
		}
	} else {
		log.Printf("Invalid open format for entry: %v", e[1])
		return 0, [5]float64{}
	}

	// Аналогично для High (e[2]), Low (e[3]), Close (e[4])
	if high, ok := e[2].(float64); ok {
		m[1] = high
	} else if highStr, ok := e[2].(string); ok {
		if high, err := strconv.ParseFloat(highStr, 64); err == nil {
			m[1] = high
		} else {
			return 0, [5]float64{}
		}
	} else {
		return 0, [5]float64{}
	}

	if low, ok := e[3].(float64); ok {
		m[2] = low
	} else if lowStr, ok := e[3].(string); ok {
		if low, err := strconv.ParseFloat(lowStr, 64); err == nil {
			m[2] = low
		} else {
			return 0, [5]float64{}
		}
	} else {
		return 0, [5]float64{}
	}

	if closeVal, ok := e[4].(float64); ok {
		m[3] = closeVal
	} else if closeStr, ok := e[4].(string); ok {
		if closeVal, err := strconv.ParseFloat(closeStr, 64); err == nil {
			m[3] = closeVal
		} else {
			return 0, [5]float64{}
		}
	} else {
		return 0, [5]float64{}
	}

	// Обработка Volume (e[6])
	if volume, ok := e[6].(float64); ok {
		m[4] = volume
	} else if volumeStr, ok := e[6].(string); ok {
		if volume, err := strconv.ParseFloat(volumeStr, 64); err == nil {
			m[4] = volume
		} else {
			log.Printf("Invalid volume format for entry: %v", e[6])
			return 0, [5]float64{}
		}
	} else {
		log.Printf("Invalid volume format for entry: %v", e[6])
		return 0, [5]float64{}
	}
	return time, m
}
