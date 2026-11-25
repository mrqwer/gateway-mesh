package repository

import (
	"context"

	userpb "github.com/mrqwer/gateway-mesh/proto/user"
)

// AuthRepository is a thin adapter over the user-service gRPC client.
// auth-service never touches a user row directly - user-service is the
// sole owner of that data (cross-service access only via contracts, per
// docs/ARCHITECTURE.md).
type AuthRepository struct {
	UserClient userpb.UserServiceClient
}

func NewAuthRepository(client userpb.UserServiceClient) *AuthRepository {
	return &AuthRepository{UserClient: client}
}

func (r *AuthRepository) GetUserByEmail(ctx context.Context, email string) (*userpb.UserResponse, error) {
	return r.UserClient.GetUserByEmail(ctx, &userpb.GetUserByEmailRequest{Email: email})
}

func (r *AuthRepository) CreateUser(ctx context.Context, name, email, password string) (*userpb.UserResponse, error) {
	return r.UserClient.CreateUser(ctx, &userpb.CreateUserRequest{Name: name, Email: email, Password: password})
}
