package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/mrqwer/gateway-mesh/pkg/apperr"
	"github.com/mrqwer/gateway-mesh/proto/audit"
	"github.com/mrqwer/gateway-mesh/proto/recon"
)

// verifyTimeout: Verify scans the whole chain, longer than requestTimeout.
const verifyTimeout = 60 * time.Second

func VerifyAudit(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), verifyTimeout)
		defer cancel()
		v, err := clients.Audit.Verify(ctx, &audit.VerifyRequest{})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{
			"ok": v.Ok, "checked": v.Checked, "broken_at_seq": v.BrokenAtSeq,
			"head_seq": v.HeadSeq, "head_hash": v.HeadHash,
		})
	}
}

func ListAuditEvents(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := withTimeout(c)
		defer cancel()
		limit, _ := strconv.Atoi(c.Query("limit"))
		resp, err := clients.Audit.ListEvents(ctx, &audit.ListEventsRequest{AggregateId: c.Query("aggregate_id"), Limit: int32(limit)})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		items := make([]gin.H, 0, len(resp.Events))
		for _, e := range resp.Events {
			items = append(items, gin.H{"seq": e.Seq, "event": json.RawMessage(e.Record), "hash": e.Hash})
		}
		c.JSON(http.StatusOK, gin.H{"events": items})
	}
}

// RunRecon reconciles on demand (it also runs every RECON_INTERVAL_SECONDS).
func RunRecon(clients *ServiceClients) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), verifyTimeout)
		defer cancel()
		r, err := clients.Recon.Run(ctx, &recon.RunRequest{})
		if err != nil {
			apperr.Write(c, err)
			return
		}
		items := make([]gin.H, 0, len(r.Discrepancies))
		for _, d := range r.Discrepancies {
			items = append(items, gin.H{"check": d.Check, "id": d.Id, "expected_cents": d.ExpectedCents, "actual_cents": d.ActualCents})
		}
		c.JSON(http.StatusOK, gin.H{"ran_at": r.RanAt, "checked": r.Checked, "discrepancies": items})
	}
}
