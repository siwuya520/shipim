package transfer

import (
	"context"
	"errors"

	"github.com/shipim/shipim/internal/domain"
)

func (p *Pipeline) SetGuildStore(s domain.GuildStore) { p.guilds = s }

func (p *Pipeline) commitOrdered(ctx context.Context, k domain.ConvKey, epoch uint64, batch []domain.Message) error {
	start := 0
	for i, m := range batch {
		c := m.GuildCommand
		if c == nil {
			continue
		}
		if c.ConvKey != k || c.Validate() != nil {
			return errors.New("invalid guild command partition or payload")
		}
		if i > start {
			if err := p.commitDurable(ctx, k, epoch, batch[start:i]); err != nil {
				return err
			}
		}
		if err := p.applyGuild(ctx, k, epoch, *c); err != nil {
			if errors.Is(err, domain.ErrStaleWriterEpoch) {
				p.markStaleEpoch(k.String())
			}
			return err
		}
		start = i + 1
	}
	if start < len(batch) {
		return p.commitDurable(ctx, k, epoch, batch[start:])
	}
	return nil
}

func (p *Pipeline) applyGuild(ctx context.Context, k domain.ConvKey, epoch uint64, c domain.GuildCommand) error {
	t, ok := p.timeline.(domain.GuildTimeline)
	if !ok || p.guilds == nil {
		return errors.New("ordered guild stores unavailable")
	}
	h, err := p.timeline.GetConvHeadMeta(ctx, k.String())
	if err != nil {
		return err
	}
	if h.WriterEpoch != epoch {
		return domain.ErrStaleWriterEpoch
	}
	if h.AllocatedSeq != h.ReadableSeq {
		return errors.New("guild boundary has unresolved sequence gaps")
	}
	result, err := p.guilds.ApplyGuildCommand(ctx, c, h)
	if err != nil || result.Rejected != "" {
		return err
	}
	return t.SetGuildCommit(ctx, k, epoch, result)
}
