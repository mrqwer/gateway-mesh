package handler

import (
	"context"
	"errors"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mrqwer/gateway-mesh/internal/wallet/repository"
	"github.com/mrqwer/gateway-mesh/internal/wallet/service"
	walletpb "github.com/mrqwer/gateway-mesh/proto/wallet"
)

type WalletHandler struct {
	walletpb.UnimplementedWalletServiceServer
	svc    *service.WalletService
	logger *zap.Logger
}

func NewWalletHandler(svc *service.WalletService, logger *zap.Logger) *WalletHandler {
	return &WalletHandler{svc: svc, logger: logger}
}

func (h *WalletHandler) CreateWallet(ctx context.Context, req *walletpb.CreateWalletRequest) (*walletpb.WalletResponse, error) {
	w, err := h.svc.CreateWallet(ctx, req.GetUserId(), req.GetCurrency())
	if err != nil {
		return nil, h.mapError(err)
	}
	return toWalletResponse(w), nil
}

func (h *WalletHandler) GetWallet(ctx context.Context, req *walletpb.GetWalletRequest) (*walletpb.WalletResponse, error) {
	w, err := h.svc.GetWallet(ctx, req.GetId())
	if err != nil {
		return nil, h.mapError(err)
	}
	return toWalletResponse(w), nil
}

func (h *WalletHandler) GetWalletByUser(ctx context.Context, req *walletpb.GetWalletByUserRequest) (*walletpb.WalletResponse, error) {
	w, err := h.svc.GetWalletByUser(ctx, req.GetUserId())
	if err != nil {
		return nil, h.mapError(err)
	}
	return toWalletResponse(w), nil
}

func (h *WalletHandler) ListWallets(ctx context.Context, _ *walletpb.ListWalletsRequest) (*walletpb.ListWalletsResponse, error) {
	wallets, err := h.svc.ListWallets(ctx)
	if err != nil {
		return nil, h.mapError(err)
	}
	resp := &walletpb.ListWalletsResponse{Wallets: make([]*walletpb.WalletResponse, 0, len(wallets))}
	for _, w := range wallets {
		resp.Wallets = append(resp.Wallets, toWalletResponse(w))
	}
	return resp, nil
}

func (h *WalletHandler) Deposit(ctx context.Context, req *walletpb.DepositRequest) (*walletpb.TransactionResponse, error) {
	tx, err := h.svc.Deposit(ctx, req.GetWalletId(), req.GetAmountCents(), req.GetIdempotencyKey())
	if err != nil {
		return nil, h.mapError(err)
	}
	return toTransactionResponse(tx), nil
}

func (h *WalletHandler) CreateHold(ctx context.Context, req *walletpb.CreateHoldRequest) (*walletpb.HoldResponse, error) {
	hold, err := h.svc.CreateHold(ctx, req.GetWalletId(), req.GetAmountCents(), req.GetIdempotencyKey(), time.Duration(req.GetTtlSeconds())*time.Second)
	if err != nil {
		return nil, h.mapError(err)
	}
	return toHoldResponse(hold), nil
}

func (h *WalletHandler) CaptureHold(ctx context.Context, req *walletpb.CaptureHoldRequest) (*walletpb.CaptureHoldResponse, error) {
	tx, forced, err := h.svc.CaptureHold(ctx, req.GetHoldId(), req.GetAmountCents())
	if err != nil {
		return nil, h.mapError(err)
	}
	return &walletpb.CaptureHoldResponse{TransactionId: tx.ID, NewBalanceCents: tx.BalanceAfterCents, Forced: forced}, nil
}

func (h *WalletHandler) ReleaseHold(ctx context.Context, req *walletpb.ReleaseHoldRequest) (*walletpb.HoldResponse, error) {
	hold, err := h.svc.ReleaseHold(ctx, req.GetHoldId())
	if err != nil {
		return nil, h.mapError(err)
	}
	return toHoldResponse(hold), nil
}

func toHoldResponse(hd repository.Hold) *walletpb.HoldResponse {
	return &walletpb.HoldResponse{HoldId: hd.ID, Status: hd.Status, AmountCents: hd.AmountCents, ExpiresAt: hd.ExpiresAt.UTC().Format(timeLayout)}
}

func (h *WalletHandler) Withdraw(ctx context.Context, req *walletpb.WithdrawRequest) (*walletpb.TransactionResponse, error) {
	tx, err := h.svc.Withdraw(ctx, req.GetWalletId(), req.GetAmountCents(), req.GetIdempotencyKey())
	if err != nil {
		return nil, h.mapError(err)
	}
	return toTransactionResponse(tx), nil
}

func (h *WalletHandler) Transfer(ctx context.Context, req *walletpb.TransferRequest) (*walletpb.TransactionResponse, error) {
	tx, err := h.svc.Transfer(ctx, req.GetFromWalletId(), req.GetToWalletId(), req.GetAmountCents(), req.GetIdempotencyKey())
	if err != nil {
		return nil, h.mapError(err)
	}
	return toTransactionResponse(tx), nil
}

func (h *WalletHandler) Exchange(ctx context.Context, req *walletpb.ExchangeRequest) (*walletpb.TransactionResponse, error) {
	tx, err := h.svc.Exchange(ctx, req.GetUserId(), req.GetFromWalletId(), req.GetToWalletId(), req.GetFromCurrency(),
		req.GetToCurrency(), req.GetAmountOutCents(), req.GetAmountInCents(), req.GetIdempotencyKey())
	if err != nil {
		return nil, h.mapError(err)
	}
	return toTransactionResponse(tx), nil
}

func (h *WalletHandler) ListTransactions(ctx context.Context, req *walletpb.ListTransactionsRequest) (*walletpb.ListTransactionsResponse, error) {
	txs, err := h.svc.ListTransactions(ctx, req.GetWalletId())
	if err != nil {
		return nil, h.mapError(err)
	}
	resp := &walletpb.ListTransactionsResponse{Transactions: make([]*walletpb.TransactionRecord, 0, len(txs))}
	for _, t := range txs {
		record := &walletpb.TransactionRecord{
			Id:                t.ID,
			WalletId:          t.WalletID,
			Type:              t.Type,
			AmountCents:       t.AmountCents,
			BalanceAfterCents: t.BalanceAfterCents,
			CreatedAt:         t.CreatedAt.Format(timeLayout),
		}
		if t.CounterpartyWalletID != nil {
			record.CounterpartyWalletId = *t.CounterpartyWalletID
		}
		resp.Transactions = append(resp.Transactions, record)
	}
	return resp, nil
}

const timeLayout = "2006-01-02T15:04:05Z07:00"

func toWalletResponse(w repository.Wallet) *walletpb.WalletResponse {
	return &walletpb.WalletResponse{Id: w.ID, UserId: w.UserID, Currency: w.Currency, BalanceCents: w.BalanceCents,
		HeldCents: w.HeldCents, AvailableCents: w.AvailableCents()}
}

func toTransactionResponse(t repository.Transaction) *walletpb.TransactionResponse {
	return &walletpb.TransactionResponse{TransactionId: t.ID, Status: "completed", NewBalanceCents: t.BalanceAfterCents}
}

func (h *WalletHandler) mapError(err error) error {
	switch {
	case errors.Is(err, repository.ErrNotFound):
		return status.Error(codes.NotFound, "wallet not found")
	case errors.Is(err, repository.ErrWalletExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, repository.ErrInsufficientFunds):
		return status.Error(codes.FailedPrecondition, "insufficient funds")
	case errors.Is(err, repository.ErrIdempotencyReuse):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, repository.ErrCurrencyMismatch), errors.Is(err, repository.ErrNotSameOwner):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, repository.ErrHoldNotFound):
		return status.Error(codes.NotFound, "hold not found")
	case errors.Is(err, repository.ErrHoldCaptured):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, service.ErrInvalidAmount), errors.Is(err, service.ErrInvalidHold):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, service.ErrRiskDenied):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, service.ErrRiskUnavailable):
		return status.Error(codes.Unavailable, "risk check unavailable, try again shortly")
	default:
		h.logger.Error("unmapped error, returning Internal", zap.Error(err))
		return status.Error(codes.Internal, "internal error")
	}
}
