package mongostore

import (
	"context"
	"errors"

	"github.com/shipim/shipim/internal/domain"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

func (s *TimelineStore) SetGuildCommit(ctx context.Context, k domain.ConvKey, epoch uint64, r domain.GuildCommit) error {
	return s.runInTxn(ctx, func(sc mongo.SessionContext) error {
		h, err := s.lockAndFenceHeadTx(sc, k, epoch)
		if err != nil {
			return err
		}
		if r.Revision <= h.Guild.Revision {
			return nil
		}
		if r.Boundary != h.CommittedSeq || h.CommittedSeq != h.AllocatedSeq {
			return errors.New("guild transition requires a contiguous timeline at its recorded boundary")
		}
		_, err = s.heads.UpdateOne(sc, bson.M{"_id": k.String()}, bson.M{"$set": bson.M{"guild": r}})
		return err
	})
}
