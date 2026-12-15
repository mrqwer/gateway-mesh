package handlers

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/mrqwer/gateway-mesh/internal/gateway/middleware"
	"github.com/mrqwer/gateway-mesh/pkg/apperr"
	"github.com/mrqwer/gateway-mesh/proto/fx"
)

func GetFxRates(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()
		r, err := clients.Fx.GetRates(ctx, &fx.GetRatesRequest{})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"base": "USD", "per_usd": r.PerUsd, "spread_bps": r.SpreadBps})
	}
}

// CreateFxQuote locks a rate for a short time; execute it with
// POST /fx/quotes/{id}/execute.
func CreateFxQuote(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req struct {
			FromCurrency string `json:"from_currency" binding:"required"`
			ToCurrency   string `json:"to_currency" binding:"required"`
			AmountCents  int64  `json:"amount_cents" binding:"required,gt=0"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			apperr.Write(c, apperr.BadRequest(err.Error()))
			return
		}
		ctx, cancel := withTimeout(c)
		defer cancel()
		q, err := clients.Fx.CreateQuote(ctx, &fx.CreateQuoteRequest{
			UserId: middleware.CurrentUserID(c), FromCurrency: req.FromCurrency, ToCurrency: req.ToCurrency, AmountOutCents: req.AmountCents,
		})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusCreated, quoteJSON(q))
	}
}

// ExecuteFxQuote converts between two of the caller's wallets. Ownership is
// enforced by wallet-service (both wallets must belong to the caller).
func ExecuteFxQuote(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req struct {
			FromWalletID string `json:"from_wallet_id" binding:"required"`
			ToWalletID   string `json:"to_wallet_id" binding:"required"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			apperr.Write(c, apperr.BadRequest(err.Error()))
			return
		}
		ctx, cancel := withTimeout(c)
		defer cancel()
		r, err := clients.Fx.ExecuteQuote(ctx, &fx.ExecuteQuoteRequest{
			UserId: middleware.CurrentUserID(c), QuoteId: c.Param("id"), FromWalletId: req.FromWalletID, ToWalletId: req.ToWalletID,
		})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"quote": quoteJSON(r.Quote), "transaction_id": r.TransactionId})
	}
}

func quoteJSON(q *fx.Quote) gin.H {
	return gin.H{
		"id": q.Id, "from_currency": q.FromCurrency, "to_currency": q.ToCurrency, "amount_out_cents": q.AmountOutCents,
		"amount_in_cents": q.AmountInCents, "rate": q.Rate, "expires_at": q.ExpiresAt, "status": q.Status,
	}
}
