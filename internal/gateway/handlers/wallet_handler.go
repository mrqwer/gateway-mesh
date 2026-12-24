package handlers

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/mrqwer/gateway-mesh/internal/gateway/middleware"
	"github.com/mrqwer/gateway-mesh/pkg/apperr"
	"github.com/mrqwer/gateway-mesh/proto/wallet"
)

func CreateWallet(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req struct {
			Currency string `json:"currency"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			apperr.Write(c, apperr.BadRequest(err.Error()))
			return
		}

		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.Wallet.CreateWallet(ctx, &wallet.CreateWalletRequest{
			UserId:   middleware.CurrentUserID(c),
			Currency: req.Currency,
		})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusCreated, walletJSON(resp))
	}
}

func GetMyWallet(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.Wallet.GetWalletByUser(ctx, &wallet.GetWalletByUserRequest{UserId: middleware.CurrentUserID(c)})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusOK, walletJSON(resp))
	}
}

func GetWallet(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.Wallet.GetWallet(ctx, &wallet.GetWalletRequest{Id: c.Param("id")})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		if !requireOwner(c, resp.UserId) {
			return
		}
		c.JSON(http.StatusOK, walletJSON(resp))
	}
}

func DepositToWallet(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		if !ownsWallet(c, clients) {
			return
		}

		var req struct {
			AmountCents int64 `json:"amount_cents" binding:"required,gt=0"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			apperr.Write(c, apperr.BadRequest(err.Error()))
			return
		}

		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.Wallet.Deposit(ctx, &wallet.DepositRequest{
			WalletId:       c.Param("id"),
			AmountCents:    req.AmountCents,
			IdempotencyKey: idempotencyKey(c),
		})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusOK, txJSON(resp))
	}
}

func WithdrawFromWallet(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		if !ownsWallet(c, clients) {
			return
		}

		var req struct {
			AmountCents int64 `json:"amount_cents" binding:"required,gt=0"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			apperr.Write(c, apperr.BadRequest(err.Error()))
			return
		}

		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.Wallet.Withdraw(ctx, &wallet.WithdrawRequest{
			WalletId:       c.Param("id"),
			AmountCents:    req.AmountCents,
			IdempotencyKey: idempotencyKey(c),
		})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusOK, txJSON(resp))
	}
}

func TransferFromWallet(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		if !ownsWallet(c, clients) {
			return
		}

		var req struct {
			ToWalletID  string `json:"to_wallet_id" binding:"required"`
			AmountCents int64  `json:"amount_cents" binding:"required,gt=0"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			apperr.Write(c, apperr.BadRequest(err.Error()))
			return
		}

		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.Wallet.Transfer(ctx, &wallet.TransferRequest{
			FromWalletId:   c.Param("id"),
			ToWalletId:     req.ToWalletID,
			AmountCents:    req.AmountCents,
			IdempotencyKey: idempotencyKey(c),
		})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusOK, txJSON(resp))
	}
}

func ListWalletTransactions(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		if !ownsWallet(c, clients) {
			return
		}

		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.Wallet.ListTransactions(ctx, &wallet.ListTransactionsRequest{WalletId: c.Param("id")})
		if err != nil {
			apperr.Write(c, err)
			return
		}

		txs := make([]gin.H, 0, len(resp.Transactions))
		for _, t := range resp.Transactions {
			txs = append(txs, gin.H{
				"id":                     t.Id,
				"type":                   t.Type,
				"amount_cents":           t.AmountCents,
				"balance_after_cents":    t.BalanceAfterCents,
				"counterparty_wallet_id": t.CounterpartyWalletId,
				"created_at":             t.CreatedAt,
			})
		}
		c.JSON(http.StatusOK, gin.H{"transactions": txs})
	}
}

// ownsWallet fetches the :id wallet and 403s unless it belongs to the
// caller. Every mutation endpoint below (deposit/withdraw/transfer/list)
// calls this first.
func ownsWallet(c *gin.Context, clients *ServiceClients) bool {
	ctx, cancel := withTimeout(c)
	defer cancel()

	resp, err := clients.Wallet.GetWallet(ctx, &wallet.GetWalletRequest{Id: c.Param("id")})
	if err != nil {
		apperr.Write(c, err)
		return false
	}
	return requireOwner(c, resp.UserId)
}

func walletJSON(w *wallet.WalletResponse) gin.H {
	return gin.H{"id": w.Id, "user_id": w.UserId, "currency": w.Currency, "balance_cents": w.BalanceCents,
		"held_cents": w.HeldCents, "available_cents": w.AvailableCents}
}

func txJSON(t *wallet.TransactionResponse) gin.H {
	return gin.H{"transaction_id": t.TransactionId, "status": t.Status, "new_balance_cents": t.NewBalanceCents}
}
