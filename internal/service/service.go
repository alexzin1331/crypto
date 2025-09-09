package services

import (
	proto "CryptoAnalysisSystem/crypto/gen/go"
	"CryptoAnalysisSystem/crypto/kranenAPI/get_data"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"sync"
	"time"

	"CryptoAnalysisSystem/crypto/kranenAPI/data_analysis"
	"CryptoAnalysisSystem/crypto/kranenAPI/models"
	"github.com/go-redis/redis/v8"
	"github.com/gorilla/websocket"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type PostgresProvider interface {
	GetTokenForUserId(ctx context.Context, userId int64) ([]string, error)
	AddToken(ctx context.Context, userID int64, symbol string) error
	DeleteToken(ctx context.Context, userID int64, symbol string) error
}

type CryptoService struct {
	postgresClient PostgresProvider
	redisClient    *redis.Client
	log            *slog.Logger
	config         models.Config
	proto.UnimplementedCryptoServer
	subscribers     map[int64]map[*websocket.Conn]struct{}
	grpcSubscribers map[int64][]chan *proto.TokenUpdate
	mu              sync.RWMutex
}

func NewCryptoService(config models.Config, rdb *redis.Client, p PostgresProvider) *CryptoService {
	return &CryptoService{
		postgresClient:  p,
		redisClient:     rdb,
		config:          config,
		log:             slog.Default(),
		subscribers:     make(map[int64]map[*websocket.Conn]struct{}),
		grpcSubscribers: make(map[int64][]chan *proto.TokenUpdate),
	}
}

/*
How streams work?
1) we started with app.run() - redis updating once per minute for each token
2) also once per minute (immediately after redis updated) we go to analysis and ask:
"extremum is updated?" (answer is empty or not empty)
if not empty{
	-for each crypto:
	-we check the user's connections and for each users connection and push notify
	-we check
}
if empty{

}
*/

func (s *CryptoService) AddToken(ctx context.Context, req *proto.AddRequest) (*proto.Empty, error) {
	const op = "cryptoService.AddToken"
	s.log.Info("adding token")
	err := s.postgresClient.AddToken(ctx, req.UserId, req.Symbol)
	if err != nil {
		s.log.Error("error of adding token")
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	return &proto.Empty{}, nil
}

func (s *CryptoService) DeleteToken(ctx context.Context, req *proto.DeleteRequest) (*proto.Empty, error) {
	const op = "cryptoService.DeleteToken"
	s.log.Info("delete token")
	err := s.postgresClient.DeleteToken(ctx, req.UserId, req.Symbol)
	if err != nil {
		s.log.Error("error of delete token")
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	return &proto.Empty{}, nil
}

func (s *CryptoService) GetTokens(ctx context.Context, req *proto.GetRequest) (*proto.GetResponse, error) {
	// PostgreSQL
	const op = "cryptoService.GetTokens"
	s.log.Info("getting tokens")
	userTokens, err := s.postgresClient.GetTokenForUserId(ctx, req.UserId)
	if err != nil {
		s.log.Error("error of getting token for user: ", req.UserId)
		return nil, fmt.Errorf("error of getting user: %w", err)
	}
	// Redis
	var tokens []*proto.Token
	for _, tokenName := range userTokens {
		// Получаем данные из Redis
		key := fmt.Sprintf("crypto:%s:history", tokenName)
		jsonData, err := s.redisClient.Get(ctx, key).Result()
		if err != nil {
			if err == redis.Nil {
				s.log.Warn("no data in redis for token", "token", tokenName)
				continue
			}
			s.log.Error("failed to get redis data", "token", tokenName, "error", err)
			continue
		}

		var data []models.OHLCData
		if err := json.Unmarshal([]byte(jsonData), &data); err != nil {
			s.log.Error("failed to unmarshal redis data", "token", tokenName, "error", err)
			continue
		}

		if len(data) == 0 {
			s.log.Warn("no price data for token", "token", tokenName)
			continue
		}

		priceChange := data[len(data)-1].Close - data[len(data)-1].Open

		token := &proto.Token{
			Symbol:      tokenName,
			Price:       data[len(data)-1].Close,
			PriceChange: priceChange, //TODO: it 1-minute change so i'll add 5,15,30,60,240-minute candles in next versions,
			Volume:      data[len(data)-1].Volume,
			BuyVolume:   data[len(data)-1].Volume, //TODO: will be modified
			SellVolume:  data[len(data)-1].Volume, //TODO: will be modified
		}

		tokens = append(tokens, token)
	}

	return &proto.GetResponse{
		Tokens: tokens,
	}, nil
}

// SubscribeToUpdates подписка на обновления для gRPC stream
func (s *CryptoService) SubscribeToUpdates(req *proto.SubscribeRequest, stream proto.Crypto_SubscribeToUpdatesServer) error {
	userID := req.UserId
	symbols, err := s.postgresClient.GetTokenForUserId(context.Background(), userID)
	if err != nil {
		return status.Errorf(codes.Internal, "failed to get user tokens: %v", err)
	}

	// Создаем канал для обновлений
	updateChan := make(chan *proto.TokenUpdate, 100)

	// Регистрируем подписчика
	s.mu.Lock()
	s.grpcSubscribers[userID] = append(s.grpcSubscribers[userID], updateChan)
	s.mu.Unlock()

	// При отключении клиента удаляем подписку
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		channels := s.grpcSubscribers[userID]
		for i, ch := range channels {
			if ch == updateChan {
				s.grpcSubscribers[userID] = append(channels[:i], channels[i+1:]...)
				close(ch)
				break
			}
		}
	}()

	// Отправляем текущие данные при подключении
	for _, symbol := range symbols {
		token, err := s.getTokenDataFromRedis(context.Background(), symbol)
		if err != nil {
			continue
		}
		update := &proto.TokenUpdate{
			Symbol:      token.Symbol,
			Price:       token.Price,
			PriceChange: token.PriceChange,
			Volume:      token.Volume,
			BuyVolume:   token.BuyVolume,
			SellVolume:  token.SellVolume,
			Timestamp:   time.Now().Unix(),
		}
		if err := stream.Send(update); err != nil {
			return err
		}
	}

	// Обрабатываем обновления
	for update := range updateChan {
		// Проверяем, подписан ли пользователь на этот токен
		subscribed := false
		for _, symbol := range symbols {
			if symbol == update.Symbol {
				subscribed = true
				break
			}
		}
		if !subscribed {
			continue
		}

		if err := stream.Send(update); err != nil {
			return err
		}
	}

	return nil
}

// AddWebSocketSubscriber добавляет WebSocket подключение
func (s *CryptoService) AddWebSocketSubscriber(userID int64, conn *websocket.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.subscribers[userID]; !ok {
		s.subscribers[userID] = make(map[*websocket.Conn]struct{})
	}
	s.subscribers[userID][conn] = struct{}{}
}

// RemoveWebSocketSubscriber удаляет WebSocket подключение
func (s *CryptoService) RemoveWebSocketSubscriber(userID int64, conn *websocket.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if conns, ok := s.subscribers[userID]; ok {
		delete(conns, conn)
		if len(conns) == 0 {
			delete(s.subscribers, userID)
		}
	}
}

// BroadcastUpdate рассылает обновление всем подписчикам
func (s *CryptoService) BroadcastUpdate(update *proto.TokenUpdate) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// Рассылка gRPC подписчикам
	for userID, channels := range s.grpcSubscribers {
		symbols, err := s.postgresClient.GetTokenForUserId(context.Background(), userID)
		if err != nil {
			continue
		}

		// Проверяем, подписан ли пользователь на этот токен
		subscribed := false
		for _, symbol := range symbols {
			if symbol == update.Symbol {
				subscribed = true
				break
			}
		}
		if !subscribed {
			continue
		}

		for _, ch := range channels {
			select {
			case ch <- update:
			default:
				log.Printf("Could not send update to gRPC subscriber %d", userID)
			}
		}
	}

	// Рассылка WebSocket подписчикам
	for userID, conns := range s.subscribers {
		symbols, err := s.postgresClient.GetTokenForUserId(context.Background(), userID)
		if err != nil {
			continue
		}

		// Проверяем, подписан ли пользователь на этот токен
		subscribed := false
		for _, symbol := range symbols {
			if symbol == update.Symbol {
				subscribed = true
				break
			}
		}
		if !subscribed {
			continue
		}

		jsonData, err := json.Marshal(update)
		if err != nil {
			log.Printf("Failed to marshal update: %v", err)
			continue
		}

		for conn := range conns {
			if err := conn.WriteMessage(websocket.TextMessage, jsonData); err != nil {
				log.Printf("Failed to send update to WebSocket: %v", err)
				s.RemoveWebSocketSubscriber(userID, conn)
				conn.Close()
			}
		}
	}
}

// getTokenDataFromRedis получает данные токена из Redis
func (s *CryptoService) getTokenDataFromRedis(ctx context.Context, symbol string) (*proto.Token, error) {
	// Получаем основную информацию
	priceKey := fmt.Sprintf("crypto:%s:history", symbol)
	priceData, err := s.redisClient.Get(ctx, priceKey).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to get price data: %v", err)
	}

	var data []models.OHLCData
	if err := json.Unmarshal([]byte(priceData), &data); err != nil {
		return nil, fmt.Errorf("failed to unmarshal price data: %v", err)
	}

	if len(data) == 0 {
		return nil, errors.New("no price data available")
	}

	// Получаем анализ
	analysisKey := fmt.Sprintf("crypto:analysis:%s", symbol)
	analysisData, err := s.redisClient.Get(ctx, analysisKey).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to get analysis data: %v", err)
	}

	var analysis data_analysis.AnalysisResult
	if err := json.Unmarshal([]byte(analysisData), &analysis); err != nil {
		return nil, fmt.Errorf("failed to unmarshal analysis data: %v", err)
	}

	// Рассчитываем изменение цены
	priceChange := data[len(data)-1].Close - data[len(data)-1].Open

	return &proto.Token{
		Symbol:      symbol,
		Price:       data[len(data)-1].Close,
		PriceChange: priceChange,
		Volume:      data[len(data)-1].Volume,
		BuyVolume:   data[len(data)-1].Volume,
		SellVolume:  data[len(data)-1].Volume,
	}, nil
}

// StartUpdateListener запускает слушатель обновлений из Redis
func (s *CryptoService) StartUpdateListener(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second) // Проверяем каждые 30 секунд
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.checkForUpdates(ctx)
		}
	}
}

// checkForUpdates проверяет обновления в Redis и рассылает их
func (s *CryptoService) checkForUpdates(ctx context.Context) {
	symbols := s.config.Cryptocurrencies // Все отслеживаемые токены

	for _, symbol := range symbols {
		// Получаем данные из Redis
		resultKey := fmt.Sprintf("crypto:results:%s", symbol)
		jsonData, err := s.redisClient.Get(ctx, resultKey).Result()
		if err != nil {
			if err != redis.Nil {
				s.log.Warn("failed to get result data", "symbol", symbol, "error", err)
			}
			continue
		}

		var result map[string]interface{}
		if err := json.Unmarshal([]byte(jsonData), &result); err != nil {
			s.log.Warn("failed to unmarshal result data", "symbol", symbol, "error", err)
			continue
		}

		// Получаем анализ
		analysisKey := fmt.Sprintf("crypto:analysis:%s", symbol)
		analysisData, err := s.redisClient.Get(ctx, analysisKey).Result()
		if err != nil {
			s.log.Warn("failed to get analysis data", "symbol", symbol, "error", err)
			continue
		}

		var analysis data_analysis.AnalysisResult
		if err := json.Unmarshal([]byte(analysisData), &analysis); err != nil {
			s.log.Warn("failed to unmarshal analysis data", "symbol", symbol, "error", err)
			continue
		}

		// Создаем обновление
		e := make([]interface{}, 6)
		k := 1
		e[0] = result["last_update"]
		e[1] = result["last_price"]
		e[2] = result["price_change"]
		e[3] = result["last_volume"]
		e[4] = result["last_volume"]
		e[5] = result["last_volume"]
		for i := range result {
			if i != "last_update" {
				e[k] = result[i]
				k++
			}
			if i == "last_update" {
				e[0] = result[i]
			}
		}
		timeUpdate, res := get_data.InterfaceToIHCL(e)
		update := &proto.TokenUpdate{
			Symbol:      symbol,
			Price:       res[0],
			PriceChange: res[1],
			Volume:      res[2],
			BuyVolume:   res[2],
			SellVolume:  res[2],
			Timestamp:   timeUpdate,
			Analysis: &proto.AnalysisResult{
				MaxPriceUp:    analysis.MaxPriceUp.Price,
				MaxPriceDown:  analysis.MaxPriceDown.Price,
				MaxVolumeUp:   analysis.MaxVolumeUp.Volume,
				MaxVolumeDown: analysis.MaxVolumeDown.Volume,
			},
		}
		// Рассылаем обновление
		s.BroadcastUpdate(update)
	}
}
