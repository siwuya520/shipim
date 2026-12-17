package msgcore

import (
	"context"
	"errors"

	"github.com/shipim/shipim/internal/domain"
)

func (s *Service) GuildStore() (domain.GuildStore, error) {
	store, ok := s.convs.(domain.GuildStore)
	if !ok {
		return nil, errors.New("guild store unavailable")
	}
	return store, nil
}

func (s *Service) PublishGuildCommand(ctx context.Context, c domain.GuildCommand) error {
	if err := c.Validate(); err != nil {
		return err
	}
	h, found, err := s.convs.GetGroupHeader(ctx, c.AppID, c.ConvID, 0)
	if err != nil {
		return err
	}
	if !found || h.AppID != c.AppID || h.ConvID != c.ConvID {
		return errors.New("unknown guild")
	}
	return s.bus.Publish(ctx, c.ConvKey.String(), domain.Message{AppID: c.AppID, ConvID: c.ConvID, ConvType: domain.ConvTypeGroup, GuildCommand: &c})
}

func (s *Service) GuildRevision(ctx context.Context, k domain.ConvKey) (int64, error) {
	h, err := s.timeline.GetConvHeadMeta(ctx, k.String())
	return h.GuildRevision, err
}

func (s *Service) GuildRoster(ctx context.Context, k domain.ConvKey, ids []uint64) (domain.GuildRoster, error) {
	db, err := s.GuildStore()
	if err != nil {
		return domain.GuildRoster{}, err
	}
	return db.GuildRoster(ctx, k, ids)
}
func (s *Service) GuildCatalog(ctx context.Context) ([]domain.GuildCatalogEntry, error) {
	db, err := s.GuildStore()
	if err != nil {
		return nil, err
	}
	return db.GuildCatalog(ctx)
}
func (s *Service) GuildChanges(ctx context.Context, k domain.ConvKey, from, to uint64) (domain.GuildChanges, error) {
	db, err := s.GuildStore()
	if err != nil {
		return domain.GuildChanges{}, err
	}
	return db.GuildChanges(ctx, k, from, to)
}
