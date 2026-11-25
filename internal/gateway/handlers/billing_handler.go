package handlers

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/mrqwer/gateway-mesh/internal/gateway/middleware"
	"github.com/mrqwer/gateway-mesh/pkg/apperr"
	"github.com/mrqwer/gateway-mesh/proto/billing"
	"github.com/mrqwer/gateway-mesh/proto/wallet"
)

func CreateInvoice(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req struct {
			AmountCents int64  `json:"amount_cents" binding:"required,gt=0"`
			Currency    string `json:"currency"`
			Description string `json:"description"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			apperr.Write(c, apperr.BadRequest(err.Error()))
			return
		}

		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.Billing.CreateInvoice(ctx, &billing.CreateInvoiceRequest{
			UserId:      middleware.CurrentUserID(c),
			AmountCents: req.AmountCents,
			Currency:    req.Currency,
			Description: req.Description,
		})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusCreated, invoiceJSON(resp))
	}
}

func ListMyInvoices(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.Billing.ListInvoices(ctx, &billing.ListInvoicesRequest{UserId: middleware.CurrentUserID(c)})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		invoices := make([]gin.H, 0, len(resp.Invoices))
		for _, inv := range resp.Invoices {
			invoices = append(invoices, invoiceJSON(inv))
		}
		c.JSON(http.StatusOK, gin.H{"invoices": invoices})
	}
}

func GetInvoice(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.Billing.GetInvoice(ctx, &billing.GetInvoiceRequest{Id: c.Param("id")})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		if !requireOwner(c, resp.UserId) {
			return
		}
		c.JSON(http.StatusOK, invoiceJSON(resp))
	}
}

// PayInvoice charges the caller's own wallet - the wallet_id in the body
// is only ever used after GetInvoice/GetWallet ownership checks below, so
// a caller can never pay their invoice out of someone else's wallet, or
// someone else's invoice out of their own.
func PayInvoice(clients *ServiceClients) gin.HandlerFunc {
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

		invoice, err := clients.Billing.GetInvoice(ctx, &billing.GetInvoiceRequest{Id: c.Param("id")})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		if !requireOwner(c, invoice.UserId) {
			return
		}

		w, err := clients.Wallet.GetWallet(ctx, &wallet.GetWalletRequest{Id: req.WalletID})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		if !requireOwner(c, w.UserId) {
			return
		}

		resp, err := clients.Billing.PayInvoice(ctx, &billing.PayInvoiceRequest{
			Id:             c.Param("id"),
			WalletId:       req.WalletID,
			IdempotencyKey: idempotencyKey(c),
		})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusOK, invoiceJSON(resp))
	}
}

func invoiceJSON(inv *billing.GetInvoiceResponse) gin.H {
	return gin.H{
		"id":           inv.Id,
		"user_id":      inv.UserId,
		"amount_cents": inv.AmountCents,
		"currency":     inv.Currency,
		"status":       inv.Status,
		"description":  inv.Description,
		"created_at":   inv.CreatedAt,
	}
}
