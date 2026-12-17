package conv

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/shipim/shipim/internal/domain"
)

// CheckGuildReadiness compares the current online-device routes with the
// installations reported by gateways during prepare. It does no gateway RPCs.
func (d *Dispatcher) CheckGuildReadiness(ctx context.Context, k domain.ConvKey, version uint64) error {
	dir, ok := d.routes.(domain.GuildDirectory)
	if !ok || d.gateways == nil {
		return errors.New("gateway directory unavailable")
	}
	roster, found, err := d.convs.GetGroupMeta(ctx, k.AppID, k.ConvID)
	if err != nil {
		return err
	}
	if !found || roster.MemberVersion != version {
		return fmt.Errorf("%w: member version changed", domain.ErrGuildNotReady)
	}
	ready, err := dir.GuildReadyGateways(ctx, k, version)
	if err != nil {
		return err
	}
	installed := make(map[string]bool, len(ready))
	for _, id := range ready {
		installed[id] = true
	}
	members := make([]uint64, 0, len(roster.Members))
	for uid := range roster.Members {
		members = append(members, uid)
	}
	for batch := range slices.Chunk(members, 512) {
		routes, err := d.routes.BatchGetUserRoutes(ctx, k.AppID, batch)
		if err != nil {
			return err
		}
		for _, devices := range routes {
			for _, route := range devices {
				gw, found := d.gateways.GetGateway(route.GatewayID)
				if _, supportsGuild := gw.(domain.GuildPusher); !found || !supportsGuild || !installed[route.GatewayID] {
					return fmt.Errorf("%w: gateway %s has no live installation for version %d", domain.ErrGuildNotReady, route.GatewayID, version)
				}
			}
		}
	}
	return nil
}

func (d *Dispatcher) pushGuild(ctx context.Context, k domain.ConvKey, msgs []domain.Message) {
	dir, ok := d.routes.(domain.GuildDirectory)
	if !ok || d.gateways == nil {
		d.metrics.DroppedPushBatches.Add(1)
		return
	}
	ids, err := dir.GuildGateways(ctx, k)
	if err != nil {
		d.metrics.DroppedPushBatches.Add(1)
		return
	}
	for _, id := range ids {
		gw, found := d.gateways.GetGateway(id)
		p, ok := gw.(domain.GuildPusher)
		if !found || !ok {
			d.metrics.DroppedPushBatches.Add(1)
			continue
		}
		for group := range slices.Chunk(msgs, 8) {
			if err := p.PushGuild(ctx, domain.GuildBatch{ConvKey: k, Version: group[0].GuildVersion, Messages: group}); err != nil {
				d.metrics.DroppedPushBatches.Add(1)
			}
		}
	}
}
