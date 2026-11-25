package handlers

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/mrqwer/gateway-mesh/internal/gateway/middleware"
	"github.com/mrqwer/gateway-mesh/pkg/apperr"
	"github.com/mrqwer/gateway-mesh/proto/user"
)

// GetMyProfile returns the caller's own user record.
func GetMyProfile(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.User.GetUser(ctx, &user.GetUserRequest{Id: middleware.CurrentUserID(c)})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"id": resp.Id, "name": resp.Name, "email": resp.Email})
	}
}
