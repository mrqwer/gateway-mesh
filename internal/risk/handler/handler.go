package handler

import (
	"context"
	"errors"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mrqwer/gateway-mesh/internal/risk/repository"
	"github.com/mrqwer/gateway-mesh/internal/risk/service"
	riskpb "github.com/mrqwer/gateway-mesh/proto/risk"
)

type RiskHandler struct {
	riskpb.UnimplementedRiskServiceServer
	svc    *service.RiskService
	repo   *repository.RiskRepository
	logger *zap.Logger
}

func NewRiskHandler(svc *service.RiskService, repo *repository.RiskRepository, logger *zap.Logger) *RiskHandler {
	return &RiskHandler{svc: svc, repo: repo, logger: logger}
}

func (h *RiskHandler) Assess(ctx context.Context, req *riskpb.AssessRequest) (*riskpb.AssessResponse, error) {
	res, err := h.svc.Assess(ctx, service.Assessment{
		UserID: req.GetUserId(), WalletID: req.GetWalletId(), Operation: req.GetOperation(),
		AmountCents: req.GetAmountCents(), IdempotencyKey: req.GetIdempotencyKey(), Currency: req.GetCurrency(),
	})
	if err != nil {
		return nil, h.mapError(err)
	}
	return &riskpb.AssessResponse{Allowed: res.Allowed, Reason: res.Reason, DecisionId: res.DecisionID}, nil
}

func (h *RiskHandler) ListDecisions(ctx context.Context, req *riskpb.ListDecisionsRequest) (*riskpb.ListDecisionsResponse, error) {
	if req.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	limit := int(req.GetLimit())
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	ds, err := h.repo.ListDecisions(ctx, req.GetUserId(), limit)
	if err != nil {
		return nil, h.mapError(err)
	}
	resp := &riskpb.ListDecisionsResponse{Decisions: make([]*riskpb.Decision, 0, len(ds))}
	for _, d := range ds {
		resp.Decisions = append(resp.Decisions, &riskpb.Decision{
			Id: d.ID, UserId: d.UserID, WalletId: d.WalletID, Operation: d.Operation,
			AmountCents: d.AmountCents, Reason: d.Reason, CreatedAt: d.CreatedAt.Format(time.RFC3339),
		})
	}
	return resp, nil
}

func (h *RiskHandler) BlockUser(ctx context.Context, req *riskpb.BlockUserRequest) (*riskpb.BlockUserResponse, error) {
	if req.GetUserId() == "" || req.GetReason() == "" || req.GetOperator() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id, reason and operator are required")
	}
	if err := h.repo.Block(ctx, req.GetUserId(), req.GetReason(), req.GetOperator()); err != nil {
		return nil, h.mapError(err)
	}
	h.logger.Warn("user blocked", zap.String("user_id", req.GetUserId()), zap.String("reason", req.GetReason()), zap.String("operator", req.GetOperator()))
	return &riskpb.BlockUserResponse{}, nil
}

func (h *RiskHandler) UnblockUser(ctx context.Context, req *riskpb.UnblockUserRequest) (*riskpb.UnblockUserResponse, error) {
	if req.GetUserId() == "" || req.GetOperator() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id and operator are required")
	}
	if err := h.repo.Unblock(ctx, req.GetUserId(), req.GetOperator()); err != nil {
		return nil, h.mapError(err)
	}
	h.logger.Warn("user unblocked", zap.String("user_id", req.GetUserId()), zap.String("operator", req.GetOperator()))
	return &riskpb.UnblockUserResponse{}, nil
}

func (h *RiskHandler) mapError(err error) error {
	if errors.Is(err, service.ErrInvalidInput) {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	h.logger.Error("unmapped error, returning Internal", zap.Error(err))
	return status.Error(codes.Internal, "internal error")
}
