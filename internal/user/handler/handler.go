package handler

import (
	"context"
	"errors"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mrqwer/gateway-mesh/internal/user/repository"
	"github.com/mrqwer/gateway-mesh/internal/user/service"
	userpb "github.com/mrqwer/gateway-mesh/proto/user"
)

type UserHandler struct {
	userpb.UnimplementedUserServiceServer
	svc    *service.UserService
	logger *zap.Logger
}

func NewUserHandler(svc *service.UserService, logger *zap.Logger) *UserHandler {
	return &UserHandler{svc: svc, logger: logger}
}

func (h *UserHandler) CreateUser(ctx context.Context, req *userpb.CreateUserRequest) (*userpb.UserResponse, error) {
	u, err := h.svc.CreateUser(ctx, req.GetName(), req.GetEmail(), req.GetPassword())
	if err != nil {
		return nil, h.mapError(err)
	}
	return toUserResponse(u), nil
}

func (h *UserHandler) GetUser(ctx context.Context, req *userpb.GetUserRequest) (*userpb.GetUserResponse, error) {
	if req.GetId() == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	u, err := h.svc.GetUser(ctx, req.GetId())
	if err != nil {
		return nil, h.mapError(err)
	}
	return &userpb.GetUserResponse{Id: u.ID, Name: u.Name, Email: u.Email}, nil
}

func (h *UserHandler) GetUserByEmail(ctx context.Context, req *userpb.GetUserByEmailRequest) (*userpb.UserResponse, error) {
	if req.GetEmail() == "" {
		return nil, status.Error(codes.InvalidArgument, "email is required")
	}
	u, err := h.svc.GetUserByEmail(ctx, req.GetEmail())
	if err != nil {
		return nil, h.mapError(err)
	}
	return toUserResponse(u), nil
}

func (h *UserHandler) ListUsers(ctx context.Context, req *userpb.ListUsersRequest) (*userpb.ListUsersResponse, error) {
	users, err := h.svc.ListUsers(ctx, req.GetPageToken(), int(req.GetPageSize()))
	if err != nil {
		return nil, h.mapError(err)
	}

	resp := &userpb.ListUsersResponse{Users: make([]*userpb.GetUserResponse, 0, len(users))}
	for _, u := range users {
		resp.Users = append(resp.Users, &userpb.GetUserResponse{Id: u.ID, Name: u.Name, Email: u.Email})
	}
	if len(users) > 0 {
		resp.NextPageToken = users[len(users)-1].ID
	}
	return resp, nil
}

func toUserResponse(u repository.User) *userpb.UserResponse {
	return &userpb.UserResponse{Id: u.ID, Name: u.Name, Email: u.Email, PasswordHash: u.PasswordHash}
}

func (h *UserHandler) mapError(err error) error {
	switch {
	case errors.Is(err, repository.ErrNotFound):
		return status.Error(codes.NotFound, "user not found")
	case errors.Is(err, repository.ErrEmailTaken):
		return status.Error(codes.AlreadyExists, "email already registered")
	case errors.Is(err, service.ErrInvalidInput):
		return status.Error(codes.InvalidArgument, err.Error())
	default:
		h.logger.Error("unmapped error, returning Internal", zap.Error(err))
		return status.Error(codes.Internal, "internal error")
	}
}
