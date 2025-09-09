package main

import (
	cconfig "CryptoAnalysisSystem/config"
	lconfig "CryptoAnalysisSystem/crypto/config"
	proto "CryptoAnalysisSystem/crypto/gen/go"
	"CryptoAnalysisSystem/crypto/internal/service"
	pstorage "CryptoAnalysisSystem/crypto/internal/storage"
	"CryptoAnalysisSystem/crypto/internal/ws"
	"CryptoAnalysisSystem/crypto/kranenAPI/app"
	"CryptoAnalysisSystem/crypto/kranenAPI/models"
	rstorage "CryptoAnalysisSystem/crypto/kranenAPI/storage"
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/gin-gonic/gin"
	"google.golang.org/grpc"
)

const (
	envProd = "prod"
	envDev  = "dev"
)

func main() {
	// init redis
	localCfg := lconfig.MustLoad()
	rdb, err := rstorage.Init(localCfg)
	log := SetupLogger(envDev)
	if err != nil {
		log.Error("failed to init redis:", err.Error())
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// kraken API fetcher
	if err = app.Run(ctx, localCfg, rdb); err != nil {
		log.Error("kraken api runner error:", err.Error())
		return
	}

	// init PostgreSQL
	commonCfg := cconfig.MustLoad("../")
	pg, err := pstorage.New(commonCfg.DBConf)
	if err != nil {
		log.Error("failed to connect to PostgreSQL:", err.Error())
		return
	}
	// create crypto service
	service := services.NewCryptoService(models.Config{
		Cryptocurrencies: localCfg.Cryptocurrencies,
	}, rdb, pg)

	// listen to redis updates

	go service.StartUpdateListener(ctx)

	// gRPC server
	grpcServer := grpc.NewServer()
	proto.RegisterCryptoServer(grpcServer, service)

	lis, err := net.Listen("tcp", commonCfg.ServConf.HostCrypto)
	if err != nil {
		log.Error("failed to listen on gRPC:", err.Error())
		return
	}

	// HTTP + WebSocket сервер
	router := gin.Default()
	router.GET("/ws/", func(c *gin.Context) {
		ws.WebSocketHandler(c, service)
	})

	// Канал для ошибок серверов
	serverErrChan := make(chan error, 2)

	// Запуск gRPC сервера в горутине
	go func() {
		log.Info("gRPC server listening on ", commonCfg.ServConf.HostCrypto)
		if err := grpcServer.Serve(lis); err != nil {
			serverErrChan <- fmt.Errorf("gRPC server error: %v", err)
		}
	}()

	// Запуск HTTP сервера в горутине
	go func() {
		log.Info("WebSocket server listening on ", commonCfg.ServConf.WSHost)
		if err := router.Run(commonCfg.ServConf.WSHost); err != nil {
			serverErrChan <- fmt.Errorf("HTTP server error: %v", err)
		}
	}()

	// Ожидание сигнала завершения или ошибки сервера
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigChan:
		log.Info("Received signal, shutting down...", "signal", sig)
	case err := <-serverErrChan:
		log.Error("Server error, shutting down...", "error", err)
	}

	// Graceful shutdown
	grpcServer.GracefulStop()
	cancel() // Остановка Redis-листенера
	log.Info("Server stopped")
}

func SetupLogger(env string) *slog.Logger {
	var log *slog.Logger
	switch env {
	case envProd:
		log = slog.New(
			slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}),
		)
	case envDev:
		log = slog.New(
			slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}),
		)
	default:
		log = slog.New(
			slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}),
		)
	}

	return log
}
