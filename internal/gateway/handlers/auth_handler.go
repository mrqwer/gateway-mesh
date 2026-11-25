package handlers

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/mrqwer/gateway-mesh/pkg/apperr"
	"github.com/mrqwer/gateway-mesh/proto/auth"
)

// RegisterUser returns a Gin handler that calls AuthService.Register
func RegisterUser(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req auth.RegisterRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			apperr.Write(c, apperr.BadRequest(err.Error()))
			return
		}

		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.Auth.Register(ctx, &req)
		if err != nil {
			apperr.Write(c, err)
			return
		}

		c.JSON(http.StatusCreated, gin.H{"user_id": resp.UserId})
	}
}

// LoginUser returns a Gin handler that calls AuthService.Login
func LoginUser(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req auth.LoginRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			apperr.Write(c, apperr.BadRequest(err.Error()))
			return
		}

		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.Auth.Login(ctx, &req)
		if err != nil {
			apperr.Write(c, err)
			return
		}

		c.JSON(http.StatusOK, gin.H{
			"access_token":  resp.AccessToken,
			"refresh_token": resp.RefreshToken,
		})
	}
}

// RefreshToken returns a Gin handler that calls AuthService.RefreshToken
func RefreshToken(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req auth.RefreshTokenRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			apperr.Write(c, apperr.BadRequest(err.Error()))
			return
		}

		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.Auth.RefreshToken(ctx, &req)
		if err != nil {
			apperr.Write(c, err)
			return
		}

		c.JSON(http.StatusOK, gin.H{"access_token": resp.AccessToken})
	}
}
