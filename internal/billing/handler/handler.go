package handler

import (
	"context"
	"errors"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mrqwer/gateway-mesh/internal/billing/repository"
	"github.com/mrqwer/gateway-mesh/internal/billing/service"
	billingpb "github.com/mrqwer/gateway-mesh/proto/billing"
)

type BillingHandler struct {
	billingpb.UnimplementedBillingServiceServer
	svc    *service.BillingService
	logger *zap.Logger
}

func NewBillingHandler(svc *service.BillingService, logger *zap.Logger) *BillingHandler {
	return &BillingHandler{svc: svc, logger: logger}
}

func (h *BillingHandler) CreateInvoice(ctx context.Context, req *billingpb.CreateInvoiceRequest) (*billingpb.GetInvoiceResponse, error) {
	inv, err := h.svc.CreateInvoice(ctx, req.GetUserId(), req.GetAmountCents(), req.GetCurrency(), req.GetDescription())
	if err != nil {
		return nil, h.mapError(err)
	}
	return toInvoiceResponse(inv), nil
}

func (h *BillingHandler) GetInvoice(ctx context.Context, req *billingpb.GetInvoiceRequest) (*billingpb.GetInvoiceResponse, error) {
	inv, err := h.svc.GetInvoice(ctx, req.GetId())
	if err != nil {
		return nil, h.mapError(err)
	}
	return toInvoiceResponse(inv), nil
}

func (h *BillingHandler) ListInvoices(ctx context.Context, req *billingpb.ListInvoicesRequest) (*billingpb.ListInvoicesResponse, error) {
	invoices, err := h.svc.ListInvoices(ctx, req.GetUserId())
	if err != nil {
		return nil, h.mapError(err)
	}
	resp := &billingpb.ListInvoicesResponse{Invoices: make([]*billingpb.GetInvoiceResponse, 0, len(invoices))}
	for _, inv := range invoices {
		resp.Invoices = append(resp.Invoices, toInvoiceResponse(inv))
	}
	return resp, nil
}

func (h *BillingHandler) PayInvoice(ctx context.Context, req *billingpb.PayInvoiceRequest) (*billingpb.GetInvoiceResponse, error) {
	inv, err := h.svc.PayInvoice(ctx, req.GetId(), req.GetWalletId(), req.GetIdempotencyKey())
	if err != nil {
		return nil, h.mapError(err)
	}
	return toInvoiceResponse(inv), nil
}

func toInvoiceResponse(inv repository.Invoice) *billingpb.GetInvoiceResponse {
	resp := &billingpb.GetInvoiceResponse{
		Id:          inv.ID,
		UserId:      inv.UserID,
		AmountCents: inv.AmountCents,
		Currency:    inv.Currency,
		Status:      inv.Status,
		Description: inv.Description,
		CreatedAt:   inv.CreatedAt.Format(timeLayout),
	}
	return resp
}

const timeLayout = "2006-01-02T15:04:05Z07:00"

func (h *BillingHandler) mapError(err error) error {
	switch {
	case errors.Is(err, repository.ErrNotFound):
		return status.Error(codes.NotFound, "invoice not found")
	case errors.Is(err, repository.ErrNotOpen):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, service.ErrInvalidAmount):
		return status.Error(codes.InvalidArgument, err.Error())
	default:
		// Downstream wallet errors (insufficient funds, wallet not found)
		// arrive already wrapped as gRPC status errors from the wallet
		// client call; status.FromError below recovers the real code
		// instead of collapsing everything to Internal.
		if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
			return err
		}
		h.logger.Error("unmapped error, returning Internal", zap.Error(err))
		return status.Error(codes.Internal, "internal error")
	}
}
