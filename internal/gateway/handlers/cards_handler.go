package handlers

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/mrqwer/gateway-mesh/internal/gateway/middleware"
	"github.com/mrqwer/gateway-mesh/pkg/apperr"
	"github.com/mrqwer/gateway-mesh/proto/cards"
)

func cardJSON(k *cards.Card) gin.H {
	return gin.H{"id": k.Id, "wallet_id": k.WalletId, "currency": k.Currency, "last4": k.Last4,
		"token": k.Token, "status": k.Status, "created_at": k.CreatedAt}
}

// IssueCard issues a debit card on one of the caller's wallets
// (wallet-service checks ownership through cards-service).
func IssueCard(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req struct {
			WalletID string `json:"wallet_id" binding:"required"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			apperr.Write(c, apperr.BadRequest(err.Error()))
			return
		}
		ctx, cancel := withTimeout(c)
		defer cancel()
		card, err := clients.Cards.IssueCard(ctx, &cards.IssueCardRequest{UserId: middleware.CurrentUserID(c), WalletId: req.WalletID})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusCreated, cardJSON(card))
	}
}

func ListCards(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()
		r, err := clients.Cards.ListCards(ctx, &cards.ListCardsRequest{UserId: middleware.CurrentUserID(c)})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		out := make([]gin.H, 0, len(r.Cards))
		for _, k := range r.Cards {
			out = append(out, cardJSON(k))
		}
		c.JSON(http.StatusOK, gin.H{"cards": out})
	}
}

func SetCardFrozen(clients *ServiceClients, frozen bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()
		card, err := clients.Cards.SetFrozen(ctx, &cards.SetFrozenRequest{UserId: middleware.CurrentUserID(c), CardId: c.Param("id"), Frozen: frozen})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusOK, cardJSON(card))
	}
}

func ListCardAuthorizations(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()
		r, err := clients.Cards.ListAuthorizations(ctx, &cards.ListAuthorizationsRequest{UserId: middleware.CurrentUserID(c), CardId: c.Param("id")})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		out := make([]gin.H, 0, len(r.Authorizations))
		for _, a := range r.Authorizations {
			out = append(out, gin.H{"id": a.Id, "card_id": a.CardId, "amount_cents": a.AmountCents, "captured_cents": a.CapturedCents,
				"currency": a.Currency, "merchant": a.Merchant, "mcc": a.Mcc, "status": a.Status,
				"decline_reason": a.DeclineReason, "created_at": a.CreatedAt})
		}
		c.JSON(http.StatusOK, gin.H{"authorizations": out})
	}
}
