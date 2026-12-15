package handlers

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/mrqwer/gateway-mesh/internal/gateway/middleware"
	"github.com/mrqwer/gateway-mesh/pkg/apperr"
	"github.com/mrqwer/gateway-mesh/proto/payments"
	"github.com/mrqwer/gateway-mesh/proto/wallet"
)

// CreateTopUp charges a card through the PSP and credits the caller's
// wallet once the PSP confirms. Answers 202: poll GET /payments/{id}.
func CreateTopUp(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req struct {
			WalletID    string `json:"wallet_id" binding:"required"`
			AmountCents int64  `json:"amount_cents" binding:"required,gt=0"`
			CardToken   string `json:"card_token" binding:"required"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			apperr.Write(c, apperr.BadRequest(err.Error()))
			return
		}
		ctx, cancel := withTimeout(c)
		defer cancel()

		w, err := clients.Wallet.GetWallet(ctx, &wallet.GetWalletRequest{Id: req.WalletID})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		if !requireOwner(c, w.UserId) {
			return
		}
		p, err := clients.Payments.CreateTopUp(ctx, &payments.CreateTopUpRequest{
			UserId: w.UserId, WalletId: w.Id, AmountCents: req.AmountCents, Currency: w.Currency,
			CardToken: req.CardToken, IdempotencyKey: idempotencyKey(c),
		})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusAccepted, paymentJSON(p))
	}
}

func GetPayment(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()
		p, err := clients.Payments.GetPayment(ctx, &payments.GetPaymentRequest{Id: c.Param("id")})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		if !requireOwner(c, p.UserId) {
			return
		}
		c.JSON(http.StatusOK, paymentJSON(p))
	}
}

func ListPayments(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()
		resp, err := clients.Payments.ListPayments(ctx, &payments.ListPaymentsRequest{UserId: middleware.CurrentUserID(c)})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		items := make([]gin.H, 0, len(resp.Payments))
		for _, p := range resp.Payments {
			items = append(items, paymentJSON(p))
		}
		c.JSON(http.StatusOK, gin.H{"payments": items})
	}
}

func paymentJSON(p *payments.Payment) gin.H {
	return gin.H{
		"id": p.Id, "wallet_id": p.WalletId, "amount_cents": p.AmountCents, "currency": p.Currency,
		"status": p.Status, "failure_reason": p.FailureReason, "created_at": p.CreatedAt,
	}
}

// CreatePayout sends money from the caller's wallet to a card/account
// token. Answers 202; the payout settles asynchronously (poll GET).
func CreatePayout(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req struct {
			WalletID    string `json:"wallet_id" binding:"required"`
			AmountCents int64  `json:"amount_cents" binding:"required,gt=0"`
			Destination string `json:"destination" binding:"required"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			apperr.Write(c, apperr.BadRequest(err.Error()))
			return
		}
		ctx, cancel := withTimeout(c)
		defer cancel()

		w, err := clients.Wallet.GetWallet(ctx, &wallet.GetWalletRequest{Id: req.WalletID})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		if !requireOwner(c, w.UserId) {
			return
		}
		p, err := clients.Payments.CreatePayout(ctx, &payments.CreatePayoutRequest{
			UserId: w.UserId, WalletId: w.Id, AmountCents: req.AmountCents, Currency: w.Currency,
			Destination: req.Destination, IdempotencyKey: idempotencyKey(c),
		})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusAccepted, payoutJSON(p))
	}
}

func GetPayout(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()
		p, err := clients.Payments.GetPayout(ctx, &payments.GetPayoutRequest{Id: c.Param("id")})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		if !requireOwner(c, p.UserId) {
			return
		}
		c.JSON(http.StatusOK, payoutJSON(p))
	}
}

func ListPayouts(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()
		resp, err := clients.Payments.ListPayouts(ctx, &payments.ListPaymentsRequest{UserId: middleware.CurrentUserID(c)})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		items := make([]gin.H, 0, len(resp.Payouts))
		for _, p := range resp.Payouts {
			items = append(items, payoutJSON(p))
		}
		c.JSON(http.StatusOK, gin.H{"payouts": items})
	}
}

func payoutJSON(p *payments.Payout) gin.H {
	return gin.H{
		"id": p.Id, "wallet_id": p.WalletId, "amount_cents": p.AmountCents, "currency": p.Currency,
		"status": p.Status, "failure_reason": p.FailureReason, "created_at": p.CreatedAt,
	}
}
