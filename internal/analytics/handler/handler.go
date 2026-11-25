package handler

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mrqwer/gateway-mesh/internal/analytics/repository"
	"github.com/mrqwer/gateway-mesh/internal/analytics/service"
	analyticspb "github.com/mrqwer/gateway-mesh/proto/analytics"
)

type AnalyticsHandler struct {
	analyticspb.UnimplementedAnalyticsServiceServer
	svc    *service.AnalyticsService
	logger *zap.Logger
}

func NewAnalyticsHandler(svc *service.AnalyticsService, logger *zap.Logger) *AnalyticsHandler {
	return &AnalyticsHandler{svc: svc, logger: logger}
}

// GetReport's id is "<date>:<metric_name>" (e.g. "2026-09-21:revenue_cents"),
// the same composite key ListReports hands back - a report's id is always
// something ListReports just gave you, not something you construct by hand.
func (h *AnalyticsHandler) GetReport(ctx context.Context, req *analyticspb.GetReportRequest) (*analyticspb.GetReportResponse, error) {
	date, name, ok := strings.Cut(req.GetId(), ":")
	if !ok {
		return nil, status.Error(codes.InvalidArgument, "id must be \"<date>:<metric_name>\"")
	}

	m, err := h.svc.GetMetric(ctx, date, name)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "metric not found")
		}
		h.logger.Error("unmapped error, returning Internal", zap.Error(err))
		return nil, status.Error(codes.Internal, "internal error")
	}
	return toReportResponse(m), nil
}

func (h *AnalyticsHandler) ListReports(ctx context.Context, _ *analyticspb.ListReportsRequest) (*analyticspb.ListReportsResponse, error) {
	metrics, err := h.svc.ListMetrics(ctx)
	if err != nil {
		h.logger.Error("unmapped error, returning Internal", zap.Error(err))
		return nil, status.Error(codes.Internal, "internal error")
	}
	resp := &analyticspb.ListReportsResponse{Reports: make([]*analyticspb.GetReportResponse, 0, len(metrics))}
	for _, m := range metrics {
		resp.Reports = append(resp.Reports, toReportResponse(m))
	}
	return resp, nil
}

func toReportResponse(m repository.Metric) *analyticspb.GetReportResponse {
	dateStr := m.Date.Format("2006-01-02")
	data, _ := json.Marshal(map[string]any{
		"date":        dateStr,
		"value_cents": m.ValueCents,
		"count":       m.Count,
	})
	return &analyticspb.GetReportResponse{Id: dateStr + ":" + m.Name, Type: m.Name, Data: string(data)}
}
