package config

import (
	"CryptoAnalysisSystem/crypto/kranenAPI/models"
	"github.com/ilyakaznacheev/cleanenv"
	"log"
)

const (
	configPath = "configCrypto.yaml"
)

func MustLoad() models.Config {
	config := models.Config{}
	if err := cleanenv.ReadConfig(configPath, &config); err != nil {
		log.Fatal("Can't read the local config: ", err.Error())
		return models.Config{}
	}
	return config
}
