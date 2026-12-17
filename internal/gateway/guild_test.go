//go:build linux

package gateway

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
)

// The source blocks until the request deadline. No delivery path can use the
// cached old roster while a batch is awaiting the new one.
type stalledGuildSource struct {
	domain.BizRouter
	entered chan struct{}
	once    sync.Once
}

func (s *stalledGuildSource) GuildCatalog(context.Context) ([]domain.GuildCatalogEntry, error) {
	return nil, errors.New("catalog unavailable")
}

func (s *stalledGuildSource) GuildRoster(ctx context.Context, _ domain.ConvKey, _ []uint64) (domain.GuildRoster, error) {
	s.once.Do(func() { close(s.entered) })
	<-ctx.Done()
	return domain.GuildRoster{}, ctx.Err()
}

func TestGuildWaitBoundAndVersionFence(t *testing.T) {
	src := &stalledGuildSource{entered: make(chan struct{})}
	g := New(Config{HotGuilds: true, Biz: src}, nil)
	k := domain.NewConvKey("tenant", "g:1")
	h := g.guilds
	h.rooms[k] = &guildLocal{version: 41}
	b := domain.GuildBatch{ConvKey: k, Version: 42, Messages: []domain.Message{{AppID: k.AppID, ConvID: k.ConvID, ConvType: domain.ConvTypeGroup, Seq: 101, HotPush: true, GuildVersion: 42}}}
	done := make(chan error, guildPendingBatches)
	for range guildPendingBatches {
		go func() { done <- g.PushGuild(context.Background(), b) }()
	}
	<-src.entered
	deadline := time.Now().Add(guildWait)
	for {
		h.mu.RLock()
		n := h.pending[k]
		h.mu.RUnlock()
		if n == guildPendingBatches {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("waiting calls did not fill the bounded queue")
		}
		time.Sleep(time.Millisecond)
	}
	if err := g.PushGuild(context.Background(), b); err == nil || err.Error() != "guild refresh queue full" {
		t.Fatalf("33rd batch: %v", err)
	}
	for range guildPendingBatches {
		if err := <-done; err == nil {
			t.Fatal("timeout delivered on version 41")
		}
	}
	h.mu.RLock()
	if len(h.pending) != 0 || h.bytes != 0 || h.rooms[k].version != 41 {
		t.Fatal("pending reservation leaked or roster advanced")
	}
	h.mu.RUnlock()
	b.Messages[0].Payload = make([]byte, guildPendingBytes)
	if err := g.PushGuild(context.Background(), b); err == nil || err.Error() != "guild refresh queue full" {
		t.Fatalf("gateway byte budget: %v", err)
	}
	b.Messages[0].Payload = nil
	b.Version = 40
	b.Messages[0].GuildVersion = 40
	if err := g.PushGuild(context.Background(), b); err == nil {
		t.Fatal("obsolete frame accepted")
	}
	g.refreshGuildCatalog(t.Context())
	h.gate <- struct{}{}
	err := g.registerGuild(t.Context(), k, true, 41)
	<-h.gate
	if err == nil {
		t.Fatal("expected a registration failure")
	}
	stats := g.GuildStats()
	if stats.CatalogErrors != 1 || stats.RosterErrors == 0 || stats.RegistrationErrors != 1 || stats.SupersededBatches != 1 {
		t.Fatalf("guild failure counters: %+v", stats)
	}

}
