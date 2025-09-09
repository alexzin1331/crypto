package models

const (
	PriceUp    = "extremely price up"
	PriceDown  = "extremely price down"
	VolumeUp   = "extremely volume up"
	VolumeDown = "extremely volume down"
)

type Config struct {
	Cryptocurrencies []string `yaml:"cryptocurrencies"`
	RedisAddress     string   `yaml:"redis_address"`
	RedisPassword    string   `yaml:"redis_password"`
	RedisDB          int      `yaml:"redis_db"`
}

type KrakenOHLCResponse struct {
	Error  []string               `json:"error"`
	Result map[string]interface{} `json:"result"`
}

type OHLCData struct {
	Time   int64   `json:"time"`
	Open   float64 `json:"open"`
	High   float64 `json:"high"`
	Low    float64 `json:"low"`
	Close  float64 `json:"close"`
	Volume float64 `json:"volume"`
}

// PriceVolumeData represents the price and volume data for a cryptocurrency
