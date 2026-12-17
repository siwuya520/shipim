package state

import (
	"context"
	"errors"

	"github.com/shipim/shipim/internal/domain"
)

func (s *Service) guildRegistrar() (domain.GuildRegistrar, error) {
	r, ok := s.routes.(domain.GuildRegistrar)
	if !ok {
		return nil, errors.New("guild directory unavailable")
	}
	return r, nil
}

func (s *Service) OpenGuildGateway(ctx context.Context, id, boot string) (int64, error) {
	r, err := s.guildRegistrar()
	if err != nil {
		return 0, err
	}
	return r.OpenGuildGateway(ctx, id, boot)
}
func (s *Service) UpdateGuildRoute(ctx context.Context, u domain.GuildRouteUpdate) error {
	r, err := s.guildRegistrar()
	if err != nil {
		return err
	}
	return r.UpdateGuildRoute(ctx, u)
}
