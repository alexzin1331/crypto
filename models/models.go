package models

var TokenRequest struct {
	UserID int64  `json:"user_id" binding:"required"`
	Symbol string `json:"symbol" binding:"required"`
}
