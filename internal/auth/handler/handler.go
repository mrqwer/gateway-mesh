package handler

import (
	"context"
	"errors"

	"github.com/mrqwer/gateway-mesh/internal/auth/service"
	authpb "github.com/mrqwer/gateway-mesh/proto/auth"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type AuthHandler struct {
	authpb.UnimplementedAuthServiceServer
	Service *service.AuthService
}

func NewAuthHandler(s *service.AuthService) *AuthHandler {
	return &AuthHandler{Service: s}
}

func (h *AuthHandler) Register(ctx context.Context, req *authpb.RegisterRequest) (*authpb.RegisterResponse, error) {
	userID, _, _, err := h.Service.Register(ctx, req.GetName(), req.GetEmail(), req.GetPassword())
	if err != nil {
		return nil, err // already a *status.Status from user-service (e.g. AlreadyExists)
	}
	return &authpb.RegisterResponse{UserId: userID}, nil
}

func (h *AuthHandler) Login(ctx context.Context, req *authpb.LoginRequest) (*authpb.LoginResponse, error) {
	accessToken, refreshToken, err := h.Service.Login(ctx, req.Email, req.Password)
	if err != nil {
		if errors.Is(err, service.ErrInvalidCredentials) {
			return nil, status.Error(codes.Unauthenticated, "invalid credentials")
		}
		return nil, status.Error(codes.Internal, "internal error")
	}

	return &authpb.LoginResponse{
		AccessToken:  accessToken,
		RefreshToken: refreshToken,
	}, nil
}

func (h *AuthHandler) RefreshToken(ctx context.Context, req *authpb.RefreshTokenRequest) (*authpb.RefreshTokenResponse, error) {
	accessToken, err := h.Service.Refresh(ctx, req.RefreshToken)
	if errors.Is(err, service.ErrInvalidRefreshToken) {
		return nil, status.Error(codes.Unauthenticated, "invalid refresh token")
	}
	if err != nil {
		return nil, status.Error(codes.Unavailable, "cannot check the token right now")
	}

	return &authpb.RefreshTokenResponse{AccessToken: accessToken}, nil
}

func (h *AuthHandler) Logout(ctx context.Context, req *authpb.LogoutRequest) (*authpb.LogoutResponse, error) {
	if err := h.Service.Logout(ctx, req.GetRefreshToken(), req.GetAllSessions()); err != nil {
		return nil, status.Error(codes.Unavailable, "cannot revoke the token right now")
	}
	return &authpb.LogoutResponse{}, nil
}
