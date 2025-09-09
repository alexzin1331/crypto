package ws

import (
	services "CryptoAnalysisSystem/crypto/internal/service"
	"CryptoAnalysisSystem/pkg/jwt"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"net/http"
	"strconv"
	"strings"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func WebSocketHandler(c *gin.Context, s *services.CryptoService) {
	// 1. Извлекаем user_id
	userID, err := strconv.ParseInt(c.Query("user_id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid user_id"})
		return
	}

	// 2. Получаем JWT из заголовка
	authHeader := c.GetHeader("Authorization")
	if authHeader == "" {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "Authorization header missing"})
		return
	}
	tokenStr := strings.TrimPrefix(authHeader, "Bearer ")

	// 3. Проверяем токен
	claims, err := jwt.VerifyToken(tokenStr)
	if err != nil {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid token"})
		return
	}

	// 4. Сверяем user_id в токене с query
	claimUID, ok := claims["uid"].(float64)
	if !ok || int64(claimUID) != userID {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "token does not match user_id"})
		return
	}

	// 5. Апгрейдим соединение
	conn, err := upgrader.Upgrade(c.Writer, c.Request, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	// 6. Регистрируем соединение
	s.AddWebSocketSubscriber(userID, conn)
	defer s.RemoveWebSocketSubscriber(userID, conn)

	// 7. Слушаем входящие сообщения
	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			break
		}
	}
}
