package config

import (
	"log"
	"os"
	"runtime"

	"github.com/joho/godotenv"
)

type Config struct {
	AppHost        string
	AppPort        string
	RedisHost      string
	RedisPassword  string
	KafkaURL       string
	WorkerPoolSize int
}

func LoadConfig() *Config {
	if err := godotenv.Load("../../.env"); err != nil {
		log.Fatalf("Error loading .env file: %s", err.Error())
	}

	return &Config{
		AppHost:        os.Getenv("APP_HOST"),
		WorkerPoolSize: 10 * runtime.NumCPU(),
		AppPort:        os.Getenv("APP_PORT"),
		RedisHost:      os.Getenv("REDIS_HOST"),
		RedisPassword:  os.Getenv("REDIS_PASSWORD"),
	}
}
