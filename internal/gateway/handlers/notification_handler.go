package handlers

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/mrqwer/gateway-mesh/pkg/apperr"
	"github.com/mrqwer/gateway-mesh/proto/notification"
)

// ListNotifications returns recent notifications. The current proto
// contract (proto/notification/notification.proto) doesn't carry a
// user_id filter on ListNotifications, so this is a recent-activity feed
// rather than a per-user inbox - see docs/API.md for the documented
// limitation and the contract change that would add filtering.
func ListNotifications(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.Notification.ListNotifications(ctx, &notification.ListNotificationsRequest{})
		if err != nil {
			apperr.Write(c, err)
			return
		}

		items := make([]gin.H, 0, len(resp.Notifications))
		for _, n := range resp.Notifications {
			items = append(items, gin.H{"id": n.Id, "user_id": n.UserId, "message": n.Message, "status": n.Status})
		}
		c.JSON(http.StatusOK, gin.H{"notifications": items})
	}
}
