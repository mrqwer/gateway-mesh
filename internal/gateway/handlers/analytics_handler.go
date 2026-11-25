package handlers

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/mrqwer/gateway-mesh/pkg/apperr"
	"github.com/mrqwer/gateway-mesh/proto/analytics"
)

func ListReports(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.Analytics.ListReports(ctx, &analytics.ListReportsRequest{})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		items := make([]gin.H, 0, len(resp.Reports))
		for _, r := range resp.Reports {
			items = append(items, gin.H{"id": r.Id, "type": r.Type, "data": r.Data})
		}
		c.JSON(http.StatusOK, gin.H{"reports": items})
	}
}

func GetReport(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()

		resp, err := clients.Analytics.GetReport(ctx, &analytics.GetReportRequest{Id: c.Param("id")})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"id": resp.Id, "type": resp.Type, "data": resp.Data})
	}
}
