package handler

import (
	"context"
	"errors"

	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mrqwer/gateway-mesh/internal/notification/repository"
	"github.com/mrqwer/gateway-mesh/internal/notification/service"
	notificationpb "github.com/mrqwer/gateway-mesh/proto/notification"
)

type NotificationHandler struct {
	notificationpb.UnimplementedNotificationServiceServer
	svc    *service.NotificationService
	logger *zap.Logger
}

func NewNotificationHandler(svc *service.NotificationService, logger *zap.Logger) *NotificationHandler {
	return &NotificationHandler{svc: svc, logger: logger}
}

func (h *NotificationHandler) GetNotification(ctx context.Context, req *notificationpb.GetNotificationRequest) (*notificationpb.GetNotificationResponse, error) {
	n, err := h.svc.GetNotification(ctx, req.GetId())
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, status.Error(codes.NotFound, "notification not found")
		}
		h.logger.Error("unmapped error, returning Internal", zap.Error(err))
		return nil, status.Error(codes.Internal, "internal error")
	}
	return &notificationpb.GetNotificationResponse{Id: n.ID, UserId: n.UserID, Message: n.Message, Status: n.Status}, nil
}

func (h *NotificationHandler) ListNotifications(ctx context.Context, req *notificationpb.ListNotificationsRequest) (*notificationpb.ListNotificationsResponse, error) {
	if req.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	notifications, err := h.svc.ListNotifications(ctx, req.GetUserId())
	if err != nil {
		h.logger.Error("unmapped error, returning Internal", zap.Error(err))
		return nil, status.Error(codes.Internal, "internal error")
	}
	resp := &notificationpb.ListNotificationsResponse{Notifications: make([]*notificationpb.GetNotificationResponse, 0, len(notifications))}
	for _, n := range notifications {
		resp.Notifications = append(resp.Notifications, &notificationpb.GetNotificationResponse{
			Id: n.ID, UserId: n.UserID, Message: n.Message, Status: n.Status,
		})
	}
	return resp, nil
}
