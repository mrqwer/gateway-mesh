package handlers

import (
	"crypto/subtle"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"github.com/mrqwer/gateway-mesh/internal/gateway/middleware"
	"github.com/mrqwer/gateway-mesh/pkg/apperr"
	"github.com/mrqwer/gateway-mesh/proto/risk"
)

// ListMyRiskDecisions answers "why was my payment declined?" for the caller.
func ListMyRiskDecisions(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()

		limit, _ := strconv.Atoi(c.Query("limit"))
		resp, err := clients.Risk.ListDecisions(ctx, &risk.ListDecisionsRequest{UserId: middleware.CurrentUserID(c), Limit: int32(limit)})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		items := make([]gin.H, 0, len(resp.Decisions))
		for _, d := range resp.Decisions {
			items = append(items, gin.H{
				"id": d.Id, "wallet_id": d.WalletId, "operation": d.Operation,
				"amount_cents": d.AmountCents, "reason": d.Reason, "created_at": d.CreatedAt,
			})
		}
		c.JSON(http.StatusOK, gin.H{"decisions": items})
	}
}

// AdminToken guards the /admin routes: each operator has their own token
// (X-Admin-Token), so every admin action carries a name; block/unblock
// write it into the audit log. No tokens configured = routes closed.
// ponytail: static tokens. Move to SSO-backed operator auth (roles in an
// OIDC token, MFA) when operators are more than a handful of people.
func AdminToken(tokens map[string]string) gin.HandlerFunc {
	return func(c *gin.Context) {
		got := []byte(c.GetHeader("X-Admin-Token"))
		operator := ""
		for token, name := range tokens { // compare with all: no early exit to time
			if subtle.ConstantTimeCompare(got, []byte(token)) == 1 {
				operator = name
			}
		}
		if operator == "" {
			apperr.Write(c, apperr.Forbidden("admin access required"))
			return
		}
		c.Set("operator", operator)
		c.Next()
	}
}

func BlockUser(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		var body struct {
			UserID string `json:"user_id" binding:"required"`
			Reason string `json:"reason" binding:"required"`
		}
		if err := c.ShouldBindJSON(&body); err != nil {
			apperr.Write(c, apperr.BadRequest("user_id and reason are required"))
			return
		}
		ctx, cancel := withTimeout(c)
		defer cancel()
		if _, err := clients.Risk.BlockUser(ctx, &risk.BlockUserRequest{UserId: body.UserID, Reason: body.Reason, Operator: c.GetString("operator")}); err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"user_id": body.UserID, "blocked": true})
	}
}

func UnblockUser(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()
		if _, err := clients.Risk.UnblockUser(ctx, &risk.UnblockUserRequest{UserId: c.Param("user_id"), Operator: c.GetString("operator")}); err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"user_id": c.Param("user_id"), "blocked": false})
	}
}
