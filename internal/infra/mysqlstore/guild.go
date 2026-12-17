package mysqlstore

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/shipim/shipim/internal/domain"
)

const guildStateDDL = `CREATE TABLE IF NOT EXISTS im_hot_guilds (
 app_id VARCHAR(64) NOT NULL, conv_id VARCHAR(128) NOT NULL,
 prepared BOOLEAN NOT NULL, hot BOOLEAN NOT NULL,
 PRIMARY KEY (app_id,conv_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`
const guildEventsDDL = `CREATE TABLE IF NOT EXISTS im_guild_events (
 revision BIGINT NOT NULL AUTO_INCREMENT, app_id VARCHAR(64) NOT NULL, conv_id VARCHAR(128) NOT NULL,
 event_id VARBINARY(128) NOT NULL, action VARCHAR(16) NOT NULL, user_id BIGINT UNSIGNED NOT NULL,
 member_version BIGINT UNSIGNED NOT NULL, boundary_seq BIGINT NOT NULL, hot BOOLEAN NOT NULL,
 rejected VARCHAR(80) NOT NULL DEFAULT '',
 PRIMARY KEY(revision), UNIQUE KEY uk_guild_event(app_id,conv_id,event_id),
 INDEX idx_guild_version(app_id,conv_id,member_version,revision)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`

// All callers already hold an exclusive lock on the group row.
func checkUnmanaged(ctx context.Context, tx *sql.Tx, app, conv string) error {
	var v int
	err := tx.QueryRowContext(ctx, "SELECT 1 FROM im_hot_guilds WHERE app_id=? AND conv_id=? FOR UPDATE", app, conv).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return errors.New("managed guild requires an ordered membership command")
}

type guildReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func readGuildEvent(ctx context.Context, db guildReader, k domain.ConvKey, id string) (domain.GuildCommit, error) {
	var r domain.GuildCommit

	err := db.QueryRowContext(ctx, `SELECT revision,member_version,boundary_seq,hot,rejected,action,user_id
 FROM im_guild_events WHERE app_id=? AND conv_id=? AND event_id=?`, k.AppID, k.ConvID, id).Scan(&r.Revision, &r.MemberVersion, &r.Boundary, &r.Hot, &r.Rejected, &r.Action, &r.UserID)
	return r, err
}

func (s *ConvStore) GuildEvent(ctx context.Context, k domain.ConvKey, id string) (domain.GuildCommit, bool, error) {
	r, err := readGuildEvent(ctx, s.db, k, id)
	if errors.Is(err, sql.ErrNoRows) {
		return r, false, nil
	}
	return r, err == nil, err
}

// The group lock serializes both ordered commands and legacy administrative writes.
// An event replay returns its original result, including a leave at sequence zero.
func (s *ConvStore) ApplyGuildCommand(ctx context.Context, c domain.GuildCommand, h domain.ConvHeadMeta) (domain.GuildCommit, error) {
	var r domain.GuildCommit
	if err := c.Validate(); err != nil {
		return r, err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return r, err
	}
	defer tx.Rollback()
	var app, conv string
	err = tx.QueryRowContext(ctx, "SELECT app_id,conv_id,member_version FROM im_groups WHERE app_id=? AND conv_id=? FOR UPDATE", c.AppID, c.ConvID).Scan(&app, &conv, &r.MemberVersion)
	if err != nil {
		return r, err
	}
	if app != c.AppID || conv != c.ConvID {
		return r, errors.New("guild key must be canonical")
	}
	prev, err := readGuildEvent(ctx, tx, c.ConvKey, c.EventID)
	if err == nil {
		if prev.Action != c.Action || prev.UserID != c.UserID {
			prev.Rejected = "event ID reused with different command"
		}
		return prev, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return r, err
	}
	var prepared bool
	err = tx.QueryRowContext(ctx, "SELECT prepared,hot FROM im_hot_guilds WHERE app_id=? AND conv_id=?", app, conv).Scan(&prepared, &r.Hot)
	managed := err == nil
	if !managed && !errors.Is(err, sql.ErrNoRows) {
		return r, err
	}
	r.Action, r.UserID = c.Action, c.UserID
	r.Boundary = h.ReadableSeq
	switch c.Action {
	case "prepare", "activate", "deactivate":
		if c.Action == "activate" && !prepared {
			r.Rejected = "prepare guild first"
			break
		}
		if c.Action == "activate" && c.ExpectedMemberVersion > 0 && c.ExpectedMemberVersion != r.MemberVersion {
			r.Rejected = "member version changed after readiness check"
			break
		}
		if c.Action == "deactivate" && !managed {
			r.Rejected = "guild is not managed"
			break
		}
		prepared = c.Action != "deactivate"
		if c.Action != "prepare" {
			r.Hot = c.Action == "activate"
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO im_hot_guilds(app_id,conv_id,prepared,hot) VALUES(?,?,?,?)
    ON DUPLICATE KEY UPDATE prepared=VALUES(prepared),hot=VALUES(hot)`, app, conv, prepared, r.Hot)
		if err != nil {
			return r, err
		}
	case "join", "leave":
		// Membership ordering applies to ordinary groups as well. The row
		// fences legacy writes without opting the group into hot delivery.
		if !managed {
			if _, err := tx.ExecContext(ctx, "INSERT INTO im_hot_guilds(app_id,conv_id,prepared,hot) VALUES(?,?,0,0)", app, conv); err != nil {
				return r, err
			}
		}
		var joinSeq int64
		err = tx.QueryRowContext(ctx, "SELECT join_min_seq FROM im_group_members WHERE app_id=? AND conv_id=? AND user_id=?", app, conv, c.UserID).Scan(&joinSeq)
		member := err == nil
		if !member && !errors.Is(err, sql.ErrNoRows) {
			return r, err
		}
		err = nil
		groupID := strings.TrimPrefix(conv, "g:")
		if c.Action == "join" && !member {
			r.MemberVersion, err = addGroupMemberTx(ctx, tx, app, groupID, conv, c.UserID, r.Boundary)
			if err == nil {
				_, err = tx.ExecContext(ctx, "UPDATE im_user_conversations SET last_msg_seq=0,last_msg_brief='',last_msg_time_ms=0 WHERE app_id=? AND conv_id=? AND user_id=?", app, conv, c.UserID)
			}
		}
		if c.Action == "leave" && member {
			var frozen domain.ConvBriefSnapshot
			if h.LastMsgSeq > joinSeq && h.LastMsgSeq <= r.Boundary {
				frozen = domain.ConvBriefSnapshot{LastMsgSeq: h.LastMsgSeq, LastMsgBrief: h.LastMsgBrief, LastMsgTimeMs: h.LastMsgTimeMs}
			}
			r.MemberVersion, err = removeGroupMemberTx(ctx, tx, app, conv, c.UserID, r.Boundary, frozen)
		}
		if err != nil {
			return r, err
		}
	}
	ins, err := tx.ExecContext(ctx, `INSERT INTO im_guild_events(app_id,conv_id,event_id,action,user_id,member_version,boundary_seq,hot,rejected)
 VALUES(?,?,?,?,?,?,?,?,?)`, app, conv, c.EventID, c.Action, c.UserID, r.MemberVersion, r.Boundary, r.Hot, r.Rejected)
	if err != nil {
		return r, err
	}
	r.Revision, err = ins.LastInsertId()
	if err != nil {
		return r, err
	}
	return r, tx.Commit()
}

func (s *ConvStore) GuildCatalog(ctx context.Context) ([]domain.GuildCatalogEntry, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT g.app_id,g.conv_id,g.member_version FROM im_hot_guilds h JOIN im_groups g USING(app_id,conv_id) WHERE h.prepared=1`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var res []domain.GuildCatalogEntry
	for rows.Next() {
		var v domain.GuildCatalogEntry
		if err := rows.Scan(&v.AppID, &v.ConvID, &v.Version); err != nil {
			return nil, err
		}
		res = append(res, v)
	}
	return res, rows.Err()
}

func (s *ConvStore) GuildRoster(ctx context.Context, k domain.ConvKey, uids []uint64) (domain.GuildRoster, error) {
	r := domain.GuildRoster{ConvKey: k, Members: make(map[uint64]int64)}
	if !k.ValidGuild() || len(uids) > 512 {
		return r, errors.New("invalid guild or roster page")
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return r, err
	}
	defer tx.Rollback()
	err = tx.QueryRowContext(ctx, `SELECT g.app_id,g.conv_id,g.member_version FROM im_hot_guilds h JOIN im_groups g USING(app_id,conv_id)
 WHERE h.app_id=? AND h.conv_id=? AND h.prepared=1`, k.AppID, k.ConvID).Scan(&r.AppID, &r.ConvID, &r.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return r, domain.ErrGuildNotPrepared
	}
	if err != nil {
		return r, err
	}
	if r.ConvKey != k {
		return r, errors.New("guild key must be canonical")
	}
	if len(uids) > 0 {
		args := []any{k.AppID, k.ConvID}
		for _, uid := range uids {
			args = append(args, uid)
		}
		rows, err := tx.QueryContext(ctx, "SELECT user_id,join_min_seq FROM im_group_members WHERE app_id=? AND conv_id=? AND user_id IN ("+strings.TrimSuffix(strings.Repeat("?,", len(uids)), ",")+")", args...)
		if err != nil {
			return r, err
		}
		defer rows.Close()
		for rows.Next() {
			var uid uint64
			var seq int64
			if err := rows.Scan(&uid, &seq); err != nil {
				return r, err
			}
			r.Members[uid] = seq
		}
		if err := rows.Err(); err != nil {
			return r, err
		}
		if err := rows.Close(); err != nil {
			return r, err
		}
	}
	return r, tx.Commit()
}

func (s *ConvStore) GuildChanges(ctx context.Context, k domain.ConvKey, from, to uint64) (domain.GuildChanges, error) {
	var delta domain.GuildChanges
	if !k.ValidGuild() || from == 0 || to <= from || to-from > 128 {
		return delta, nil
	}
	// The first membership event at each new version made the change. Later no-op
	// requests may have the same version. An incomplete range requires a snapshot.
	rows, err := s.db.QueryContext(ctx, `SELECT member_version,user_id FROM im_guild_events
 WHERE app_id=? AND conv_id=? AND member_version>? AND member_version<=?
 AND rejected='' AND action IN ('join','leave') ORDER BY member_version,revision LIMIT 256`, k.AppID, k.ConvID, from, to)
	if err != nil {
		return delta, err
	}
	defer rows.Close()
	last := from
	for rows.Next() {
		var version, uid uint64
		if err := rows.Scan(&version, &uid); err != nil {
			return delta, err
		}
		if version == last {
			continue
		}
		if version != last+1 {
			return domain.GuildChanges{}, nil
		}
		delta.UserIDs = append(delta.UserIDs, uid)
		last = version
	}
	if err := rows.Err(); err != nil {
		return delta, err
	}
	delta.Complete = last == to
	return delta, nil
}
