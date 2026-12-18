// Package mysqlstore 提供基于 MySQL InnoDB 的 domain 存储接口实现。
//
// ConvStore 承担账号映射、群元数据/成员代数、用户会话状态与稀疏 @ 索引的持久化；
// 依赖唯一索引与行级 CAS 保证幂等，依赖事务保证群头与成员集合的一致性。
// 与纯内存实现（internal/infra/memory）互为生产/本地两套实现。
package mysqlstore

import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/shipim/shipim/internal/domain"
)

// ConvStore 基于 MySQL InnoDB 实现租户隔离的：
//  1. 唯一账号映射表 `im_accounts`（依赖数据库唯一索引原子处理并发注册，实现 domain.AccountStore）；
//  2. 群元数据与单向不降级扩散模式 `im_groups` + 成员代数表 `im_group_members`；
//  3. 严格字段归属隔离的用户会话状态表 `im_user_conversations`（权限字段与成员级 CAS 摘要投影互不覆写）；
//  4. 万人大群纯读扩散稀疏 `@` 索引表 `im_conv_mentions`。
type ConvStore struct {
	db           *sql.DB // 底层 MySQL 数据库连接池
	privateConvs privateConvCache
	privateBatch *privateInitBatcher
}

// NewConvStore 连接 MySQL、配置连接池参数并自动初始化所需的 5 张 InnoDB 表结构。
func NewConvStore(ctx context.Context, dsn string) (*ConvStore, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(64)
	db.SetMaxIdleConns(64)
	db.SetConnMaxLifetime(10 * time.Minute)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	s := &ConvStore{db: db, privateConvs: newPrivateConvCache(65536, 5*time.Minute)}
	if err := s.ensureSchema(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	s.privateBatch = newPrivateInitBatcher(8, s.flushPrivateInitBatch)
	return s, nil
}

// Close 关闭底层 MySQL 连接池。
func (s *ConvStore) Close() error {
	s.privateBatch.stop()
	return s.db.Close()
}

// ensureSchema 幂等创建账号映射、群组元数据、群成员、用户会话状态及稀疏 `@` 提及 5 张核心表。
func (s *ConvStore) ensureSchema(ctx context.Context) error {
	// 全部使用 IF NOT EXISTS，使服务重启与多副本启动都能重复执行而不报错。
	// im_accounts 的 uk_app_partner_pid 是账号注册的幂等键与唯一约束；
	// im_groups 主键 (app_id, conv_id)，idx_app_group 支撑按 group_id 检索；
	// im_group_members 主键含 user_id，idx_user_groups 支撑反查用户所在群；
	// im_user_conversations 把权限位与三游标收拢到一行，idx_user_sort 支撑置顶/时间排序；
	// im_conv_mentions 主键含 seq，天然去重，支撑纯读扩散大群的 @ 幂等写入与区间统计。
	ddls := []string{guildStateDDL, guildEventsDDL,
		`CREATE TABLE IF NOT EXISTS im_accounts (
			user_id    BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
			app_id     VARCHAR(64)     NOT NULL,
			partner    VARCHAR(64)     NOT NULL,
			pid        VARCHAR(128)    NOT NULL,
			created_at BIGINT          NOT NULL,
			PRIMARY KEY (user_id),
			UNIQUE KEY uk_app_partner_pid (app_id, partner, pid)
		) ENGINE=InnoDB AUTO_INCREMENT=10001 DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS im_groups (
			app_id          VARCHAR(64)     NOT NULL,
			conv_id         VARCHAR(128)    NOT NULL,
			group_id        VARCHAR(96)     NOT NULL,
			member_version  BIGINT UNSIGNED NOT NULL DEFAULT 1,
			muted_all       TINYINT(1)      NOT NULL DEFAULT 0,
			diffusion_mode  TINYINT UNSIGNED NOT NULL DEFAULT 1,
			mode_switch_seq BIGINT          NOT NULL DEFAULT 0,
			created_at      BIGINT          NOT NULL,
			updated_at      BIGINT          NOT NULL,
			PRIMARY KEY (app_id, conv_id),
			INDEX idx_app_group (app_id, group_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS im_group_members (
			app_id             VARCHAR(64)     NOT NULL,
			conv_id            VARCHAR(128)    NOT NULL,
			user_id            BIGINT UNSIGNED NOT NULL,
			join_min_seq       BIGINT          NOT NULL DEFAULT 0,
			membership_version BIGINT UNSIGNED NOT NULL DEFAULT 1,
			role               TINYINT         NOT NULL DEFAULT 0,
			joined_at          BIGINT          NOT NULL,
			PRIMARY KEY (app_id, conv_id, user_id),
			INDEX idx_user_groups (app_id, user_id)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS im_user_conversations (
			app_id             VARCHAR(64)     NOT NULL,
			user_id            BIGINT UNSIGNED NOT NULL,
			conv_id            VARCHAR(128)    NOT NULL,
			conv_type          TINYINT         NOT NULL,
			member_status      TINYINT UNSIGNED NOT NULL DEFAULT 1,
			membership_version BIGINT UNSIGNED NOT NULL DEFAULT 1,
			min_seq            BIGINT          NOT NULL DEFAULT 0,
			max_seq            BIGINT          NOT NULL DEFAULT 0,
			has_read_seq       BIGINT          NOT NULL DEFAULT 0,
			summary_seq        BIGINT          NOT NULL DEFAULT 0,
			pinned             TINYINT(1)      NOT NULL DEFAULT 0,
			muted              TINYINT(1)      NOT NULL DEFAULT 0,
			unread_at_count    INT             NOT NULL DEFAULT 0,
			last_msg_seq       BIGINT          NOT NULL DEFAULT 0,
			last_msg_brief     VARCHAR(128)    NOT NULL DEFAULT '',
			last_msg_time_ms   BIGINT          NOT NULL DEFAULT 0,
			PRIMARY KEY (app_id, user_id, conv_id),
			INDEX idx_user_sort (app_id, user_id, pinned, last_msg_time_ms)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
		`CREATE TABLE IF NOT EXISTS im_conv_mentions (
			app_id  VARCHAR(64)     NOT NULL,
			user_id BIGINT UNSIGNED NOT NULL,
			conv_id VARCHAR(128)    NOT NULL,
			seq     BIGINT          NOT NULL,
			PRIMARY KEY (app_id, user_id, conv_id, seq)
		) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	}
	for _, ddl := range ddls {
		if _, err := s.db.ExecContext(ctx, ddl); err != nil {
			return err
		}
	}
	return nil
}

// ResolveOrCreateUser 实现 domain.AccountStore：依赖 uk_app_partner_pid 唯一约束与 LAST_INSERT_ID 原子分配唯一 UserID。
func (s *ConvStore) ResolveOrCreateUser(ctx context.Context, appID, partner, pid string) (uint64, error) {
	normApp := domain.NormalizeAppID(appID)
	partner = strings.TrimSpace(partner)
	pid = strings.TrimSpace(pid)
	if partner == "" || pid == "" {
		return 0, errors.New("partner and pid required")
	}
	// 利用 ON DUPLICATE KEY UPDATE user_id = LAST_INSERT_ID(user_id)，
	// 无论首次插入还是并发冲突复用，均可由单条语句通过 LastInsertId() 原子取回对应的唯一 user_id
	res, err := s.db.ExecContext(ctx,
		`INSERT INTO im_accounts (app_id, partner, pid, created_at)
		 VALUES (?, ?, ?, ?)
		 ON DUPLICATE KEY UPDATE user_id = LAST_INSERT_ID(user_id)`,
		normApp, partner, pid, time.Now().UnixMilli(),
	)
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil || id <= 0 {
		return 0, errors.New("failed to resolve account user_id")
	}
	return uint64(id), nil
}

// EnsurePrivateConv 幂等确保单聊双方在 im_user_conversations 中均拥有有效会话记录，返回规范单聊会话 ID。
func (s *ConvStore) EnsurePrivateConv(ctx context.Context, appID string, u1, u2 uint64) (string, error) {
	normApp := domain.NormalizeAppID(appID)
	convID := domain.PrivateConvID(u1, u2)
	if u1 > u2 {
		u1, u2 = u2, u1
	}
	key := domain.ConvKey{AppID: normApp, ConvID: convID}
	// 主键顺序固定，重复初始化不改权限、游标或摘要。数据库非重复键错误必须返回给调用方。
	err := s.privateConvs.ensure(ctx, key, func() error {
		if s.privateBatch != nil {
			return s.privateBatch.submit(ctx, normApp, convID, u1, u2)
		}
		const q = `INSERT INTO im_user_conversations
		(app_id, user_id, conv_id, conv_type, member_status, membership_version)
		VALUES (?, ?, ?, ?, 1, 1), (?, ?, ?, ?, 1, 1)
		ON DUPLICATE KEY UPDATE user_id=user_id`
		_, err := s.db.ExecContext(ctx, q, normApp, u1, convID, int(domain.ConvTypePrivate), normApp, u2, convID, int(domain.ConvTypePrivate))
		return err
	})
	if err != nil {
		return "", err
	}
	return convID, nil
}

// flushPrivateInitBatch 将一批冷启动私聊初始化合并为单条多行 INSERT，按主键排序后写入以避免 InnoDB 死锁。
func (s *ConvStore) flushPrivateInitBatch(ctx context.Context, reqs []privateInitReq) error {
	if len(reqs) == 0 {
		return nil
	}
	type row struct {
		appID  string
		userID uint64
		convID string
	}
	rows := make([]row, 0, len(reqs)*2)
	for _, r := range reqs {
		rows = append(rows, row{appID: r.appID, userID: r.u1, convID: r.convID})
		if r.u2 != r.u1 {
			rows = append(rows, row{appID: r.appID, userID: r.u2, convID: r.convID})
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].appID != rows[j].appID {
			return rows[i].appID < rows[j].appID
		}
		if rows[i].userID != rows[j].userID {
			return rows[i].userID < rows[j].userID
		}
		return rows[i].convID < rows[j].convID
	})
	var sb strings.Builder
	sb.WriteString("INSERT INTO im_user_conversations (app_id, user_id, conv_id, conv_type, member_status, membership_version) VALUES ")
	args := make([]any, 0, len(rows)*4)
	for i, r := range rows {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString("(?, ?, ?, ?, 1, 1)")
		args = append(args, r.appID, r.userID, r.convID, int(domain.ConvTypePrivate))
	}
	sb.WriteString(" ON DUPLICATE KEY UPDATE user_id=user_id")
	_, err := s.db.ExecContext(ctx, sb.String(), args...)
	return err
}

// CreateOrUpdateGroup 在单事务内创建或更新群元数据与初始成员列表：
// 超过 200 人自动启用纯读扩散（且通过 GREATEST 单向不降级），已退群成员重新加入时递增 membership_version 隔离历史摘要。
func (s *ConvStore) CreateOrUpdateGroup(ctx context.Context, appID, groupID string, memberIDs []uint64, currentConvMaxSeq int64) (domain.GroupMeta, error) {
	normApp := domain.NormalizeAppID(appID)
	convID := domain.GroupConvID(groupID)
	now := time.Now().UnixMilli()
	// 成员数超过 200 人的大群直接以纯读扩散模式初始化
	initMode := domain.DiffusionWrite
	if len(memberIDs) > 200 {
		initMode = domain.DiffusionRead
	}

	// 事务边界：群元数据、每个成员的用户会话行、群成员表必须在同一事务内落地，
	// 否则会出现"群头代数已更新但成员代数未更新"的撕裂视图。
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.GroupMeta{}, err
	}
	defer func() { _ = tx.Rollback() }()

	// 写入或更新群元数据：递增 member_version，仅在从写扩散首次升级为纯读扩散时记录 mode_switch_seq
	_, err = tx.ExecContext(ctx,
		`INSERT INTO im_groups (app_id, conv_id, group_id, member_version, muted_all, diffusion_mode, mode_switch_seq, created_at, updated_at)
		 VALUES (?, ?, ?, 1, 0, ?, 0, ?, ?)
		 ON DUPLICATE KEY UPDATE
		   member_version = member_version + 1,
		   mode_switch_seq = IF(diffusion_mode = 1 AND VALUES(diffusion_mode) = 2, ?, mode_switch_seq),
		   diffusion_mode = GREATEST(diffusion_mode, VALUES(diffusion_mode)),
		   updated_at = VALUES(updated_at)`,
		normApp, convID, groupID, int(initMode), now, now, currentConvMaxSeq,
	)
	if err != nil {
		return domain.GroupMeta{}, err
	}

	// 逐个写入用户会话状态与群成员表；若原状态为已退群（member_status=2），重置入群水位并递增 membership_version
	for _, uid := range memberIDs {
		_, err = tx.ExecContext(ctx,
			`INSERT INTO im_user_conversations
			 (app_id, user_id, conv_id, conv_type, member_status, membership_version, min_seq, max_seq, has_read_seq, summary_seq)
			 VALUES (?, ?, ?, ?, 1, 1, ?, 0, ?, ?)
			 ON DUPLICATE KEY UPDATE
			   membership_version = IF(member_status = 2, membership_version + 1, membership_version),
			   min_seq = IF(member_status = 2, VALUES(min_seq), min_seq),
			   max_seq = 0,
			   has_read_seq = GREATEST(has_read_seq, VALUES(has_read_seq)),
			   summary_seq = GREATEST(summary_seq, VALUES(summary_seq)),
			   member_status = 1`,
			normApp, uid, convID, int(domain.ConvTypeGroup), currentConvMaxSeq, currentConvMaxSeq, currentConvMaxSeq,
		)
		if err != nil {
			return domain.GroupMeta{}, err
		}
		// 回查该成员最新的 membership_version，同步写入 im_group_members 保持两表代数一致
		var mVer uint64
		if err := tx.QueryRowContext(ctx,
			`SELECT membership_version FROM im_user_conversations WHERE app_id = ? AND user_id = ? AND conv_id = ?`,
			normApp, uid, convID,
		).Scan(&mVer); err != nil {
			return domain.GroupMeta{}, err
		}
		_, err = tx.ExecContext(ctx,
			`INSERT IGNORE INTO im_group_members (app_id, conv_id, user_id, join_min_seq, membership_version, role, joined_at)
			 VALUES (?, ?, ?, ?, ?, 0, ?)`,
			normApp, convID, uid, currentConvMaxSeq, mVer, now,
		)
		if err != nil {
			return domain.GroupMeta{}, err
		}
	}

	if err := checkUnmanaged(ctx, tx, normApp, convID); err != nil {
		return domain.GroupMeta{}, err
	}
	if err := tx.Commit(); err != nil {
		return domain.GroupMeta{}, err
	}
	gm, _, err := s.GetGroupMeta(ctx, normApp, convID)
	return gm, err
}

// AddGroupMember 在单事务内将用户加入群组：递增群 member_version 与成员 membership_version，
// 并将入群水位 joinSeq 设为该成员的新 min_seq/has_read_seq/summary_seq，返回最新群成员版本号。
func (s *ConvStore) AddGroupMember(ctx context.Context, appID, groupID string, uid uint64, joinSeq int64) (uint64, error) {
	normApp := domain.NormalizeAppID(appID)
	convID := domain.GroupConvID(groupID)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	ver, err := addGroupMemberTx(ctx, tx, normApp, groupID, convID, uid, joinSeq)
	if err != nil {
		return 0, err
	}
	if err = checkUnmanaged(ctx, tx, normApp, convID); err != nil {
		return 0, err
	}
	return ver, tx.Commit()
}

func addGroupMemberTx(ctx context.Context, tx *sql.Tx, normApp, groupID, convID string, uid uint64, joinSeq int64) (uint64, error) {
	now := time.Now().UnixMilli()

	_, err := tx.ExecContext(ctx,
		`INSERT INTO im_groups (app_id, conv_id, group_id, member_version, muted_all, diffusion_mode, created_at, updated_at)
		 VALUES (?, ?, ?, 1, 0, 1, ?, ?)
		 ON DUPLICATE KEY UPDATE member_version = member_version + 1, updated_at = VALUES(updated_at)`,
		normApp, convID, groupID, now, now,
	)
	if err != nil {
		return 0, err
	}

	// 重新入群时严格递增 membership_version，彻底隔离退群前的迟到旧摘要任务！
	_, err = tx.ExecContext(ctx,
		`INSERT INTO im_user_conversations
		 (app_id, user_id, conv_id, conv_type, member_status, membership_version, min_seq, max_seq, has_read_seq, summary_seq, unread_at_count)
		 VALUES (?, ?, ?, ?, 1, 1, ?, 0, ?, ?, 0)
		 ON DUPLICATE KEY UPDATE
		   member_status = 1,
		   membership_version = membership_version + 1,
		   min_seq = VALUES(min_seq),
		   max_seq = 0,
		   has_read_seq = VALUES(has_read_seq),
		   summary_seq = VALUES(summary_seq),
		   unread_at_count = 0`,
		normApp, uid, convID, int(domain.ConvTypeGroup), joinSeq, joinSeq, joinSeq,
	)
	if err != nil {
		return 0, err
	}

	var mVer uint64
	if err := tx.QueryRowContext(ctx,
		`SELECT membership_version FROM im_user_conversations WHERE app_id = ? AND user_id = ? AND conv_id = ?`,
		normApp, uid, convID,
	).Scan(&mVer); err != nil {
		return 0, err
	}

	_, err = tx.ExecContext(ctx,
		`INSERT INTO im_group_members (app_id, conv_id, user_id, join_min_seq, membership_version, role, joined_at)
		 VALUES (?, ?, ?, ?, ?, 0, ?)
		 ON DUPLICATE KEY UPDATE
		   join_min_seq = VALUES(join_min_seq),
		   membership_version = VALUES(membership_version),
		   joined_at = VALUES(joined_at)`,
		normApp, convID, uid, joinSeq, mVer, now,
	)
	if err != nil {
		return 0, err
	}

	var ver uint64
	if err := tx.QueryRowContext(ctx, `SELECT member_version FROM im_groups WHERE app_id = ? AND conv_id = ?`, normApp, convID).Scan(&ver); err != nil {
		return 0, err
	}
	return ver, nil
}

func removeGroupMemberTx(ctx context.Context, tx *sql.Tx, normApp, convID string, uid uint64, leaveSeq int64, frozen domain.ConvBriefSnapshot) (uint64, error) {
	now := time.Now().UnixMilli()

	res, err := tx.ExecContext(ctx,
		`UPDATE im_groups SET member_version = member_version + 1, updated_at = ? WHERE app_id = ? AND conv_id = ?`,
		now, normApp, convID,
	)
	if err != nil {
		return 0, err
	}
	// UPDATE 影响 0 行说明群根本不存在，直接失败；避免后续写入产生"无主"的用户会话行
	if n, _ := res.RowsAffected(); n == 0 {
		return 0, errors.New("group not found")
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM im_group_members WHERE app_id = ? AND conv_id = ? AND user_id = ?`, normApp, convID, uid); err != nil {
		return 0, err
	}

	// 若调用方传入退群前冻结快照（常用于纯读扩散大群退群），则将其固化到用户会话行中
	hasSnap := frozen.LastMsgBrief != "" || frozen.LastMsgSeq > 0

	_, err = tx.ExecContext(ctx,
		`INSERT INTO im_user_conversations
		 (app_id, user_id, conv_id, conv_type, member_status, membership_version, max_seq, last_msg_seq, last_msg_brief, last_msg_time_ms)
		 VALUES (?, ?, ?, ?, 2, 1, ?, ?, ?, ?)
		 ON DUPLICATE KEY UPDATE
		   member_status = 2,
		   membership_version = membership_version + 1,
		   max_seq = VALUES(max_seq),
		   last_msg_seq = IF(? = 1, ?, last_msg_seq),
		   last_msg_brief = IF(? = 1, ?, last_msg_brief),
		   last_msg_time_ms = IF(? = 1, ?, last_msg_time_ms)`,
		normApp, uid, convID, int(domain.ConvTypeGroup), leaveSeq, frozen.LastMsgSeq, frozen.LastMsgBrief, frozen.LastMsgTimeMs,
		hasSnap, frozen.LastMsgSeq, hasSnap, frozen.LastMsgBrief, hasSnap, frozen.LastMsgTimeMs,
	)
	if err != nil {
		return 0, err
	}

	var ver uint64
	if err := tx.QueryRowContext(ctx, `SELECT member_version FROM im_groups WHERE app_id = ? AND conv_id = ?`, normApp, convID).Scan(&ver); err != nil {
		return 0, err
	}
	return ver, nil
}

// UpgradeGroupDiffusionMode 单向将群从写扩散升级为纯读扩散（人数下降时永不自动降回写扩散）。
func (s *ConvStore) UpgradeGroupDiffusionMode(ctx context.Context, appID, convID string, switchSeq int64) (domain.DiffusionMode, error) {
	normApp := domain.NormalizeAppID(appID)
	_, err := s.db.ExecContext(ctx,
		`UPDATE im_groups
		 SET mode_switch_seq = IF(diffusion_mode = 1, ?, mode_switch_seq),
		     diffusion_mode = 2,
		     updated_at = ?
		 WHERE app_id = ? AND conv_id = ?`,
		switchSeq, time.Now().UnixMilli(), normApp, convID,
	)
	if err != nil {
		return 0, err
	}
	return domain.DiffusionRead, nil
}

// GetGroupSendAccess 通过两个完整主键点查区分群不存在与发送者不在群，权限取自同一条语句。
func (s *ConvStore) GetGroupSendAccess(ctx context.Context, appID, convID string, userID uint64) (domain.GroupSendAccess, bool, error) {
	var access domain.GroupSendAccess
	err := s.db.QueryRowContext(ctx, `SELECT g.app_id, g.muted_all, m.user_id IS NOT NULL
		 FROM im_groups g LEFT JOIN im_group_members m
		   ON m.app_id = g.app_id AND m.conv_id = g.conv_id AND m.user_id = ?
		 WHERE g.app_id = ? AND g.conv_id = ?`, userID, domain.NormalizeAppID(appID), convID).
		Scan(&access.AppID, &access.MutedAll, &access.IsMember)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.GroupSendAccess{}, false, nil
	}
	return access, err == nil, err
}

// GetGroupHeader 只在需要判断升级时寻找第 threshold+1 个成员。主键前缀限定当前群，
// 避免优化器改选 (app_id, user_id, conv_id) 索引后扫描同租户其他群。
func (s *ConvStore) GetGroupHeader(ctx context.Context, appID, convID string, threshold int) (domain.GroupHeader, bool, error) {
	normApp := domain.NormalizeAppID(appID)
	var gh domain.GroupHeader
	var muted int
	var mode uint8
	err := s.db.QueryRowContext(ctx,
		`SELECT g.app_id, g.conv_id, g.group_id, g.member_version, g.muted_all, g.diffusion_mode, g.mode_switch_seq,
		        CASE WHEN ? > 0 AND g.diffusion_mode <> ? THEN
		          (SELECT 1 FROM im_group_members m FORCE INDEX (PRIMARY)
		           WHERE m.app_id = g.app_id AND m.conv_id = g.conv_id
		           LIMIT 1 OFFSET ?) IS NOT NULL
		        ELSE 0 END
		 FROM im_groups g WHERE g.app_id = ? AND g.conv_id = ?`,
		threshold, domain.DiffusionRead, max(0, threshold), normApp, convID,
	).Scan(&gh.AppID, &gh.ConvID, &gh.GroupID, &gh.MemberVersion, &muted, &mode, &gh.ModeSwitchSeq, &gh.NeedsReadUpgrade)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.GroupHeader{}, false, nil
	}
	if err != nil {
		return domain.GroupHeader{}, false, err
	}
	gh.MutedAll = muted != 0
	if mode == 0 {
		gh.DiffusionMode = domain.DiffusionWrite
	} else {
		gh.DiffusionMode = domain.DiffusionMode(mode)
	}
	return gh, true, nil
}

// GetGroupMember 查询单个群成员的入群水位（join_min_seq）与成员代数（membership_version）。
func (s *ConvStore) GetGroupMember(ctx context.Context, appID, convID string, userID uint64) (domain.GroupMemberInfo, bool, error) {
	normApp := domain.NormalizeAppID(appID)
	info := domain.GroupMemberInfo{UserID: userID}
	err := s.db.QueryRowContext(ctx,
		`SELECT join_min_seq, membership_version FROM im_group_members WHERE app_id = ? AND conv_id = ? AND user_id = ?`,
		normApp, convID, userID,
	).Scan(&info.JoinMinSeq, &info.MembershipVersion)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.GroupMemberInfo{}, false, nil
	}
	if err != nil {
		return domain.GroupMemberInfo{}, false, err
	}
	return info, true, nil
}

// GetGroupMeta 在可重复读只读事务中一次性读取群元数据与全部成员快照，确保 member_version 与成员集合视图一致。
func (s *ConvStore) GetGroupMeta(ctx context.Context, appID, convID string) (domain.GroupMeta, bool, error) {
	normApp := domain.NormalizeAppID(appID)
	// 使用 REPEATABLE READ 只读事务，避免群头版本号与成员明细在不同时间点读出产生撕裂
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return domain.GroupMeta{}, false, err
	}
	defer tx.Rollback()

	var gm domain.GroupMeta
	var muted int
	var mode uint8
	err = tx.QueryRowContext(ctx,
		`SELECT app_id, conv_id, group_id, member_version, muted_all, diffusion_mode, mode_switch_seq
		 FROM im_groups WHERE app_id = ? AND conv_id = ?`,
		normApp, convID,
	).Scan(&gm.AppID, &gm.ConvID, &gm.GroupID, &gm.MemberVersion, &muted, &mode, &gm.ModeSwitchSeq)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.GroupMeta{}, false, nil
	}
	if err != nil {
		return domain.GroupMeta{}, false, err
	}
	gm.MutedAll = muted != 0
	if mode == 0 {
		gm.DiffusionMode = domain.DiffusionWrite
	} else {
		gm.DiffusionMode = domain.DiffusionMode(mode)
	}
	gm.Members = make(map[uint64]int64)
	gm.MemberEpochs = make(map[uint64]uint64)

	rows, err := tx.QueryContext(ctx,
		`SELECT user_id, join_min_seq, membership_version FROM im_group_members WHERE app_id = ? AND conv_id = ?`,
		normApp, convID,
	)
	if err != nil {
		return domain.GroupMeta{}, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var uid, mVer uint64
		var minSeq int64
		if err := rows.Scan(&uid, &minSeq, &mVer); err != nil {
			return domain.GroupMeta{}, false, err
		}
		gm.Members[uid] = minSeq
		gm.MemberEpochs[uid] = mVer
	}
	if err := rows.Err(); err != nil {
		return domain.GroupMeta{}, false, err
	}
	if err := rows.Close(); err != nil {
		return domain.GroupMeta{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return domain.GroupMeta{}, false, err
	}
	return gm, true, nil
}

// GetUserConvState 读取指定用户在某会话下的完整权限边界、三游标及最新消息摘要状态。
func (s *ConvStore) GetUserConvState(ctx context.Context, appID string, userID uint64, convID string) (domain.UserConvState, bool, error) {
	normApp := domain.NormalizeAppID(appID)
	var st domain.UserConvState
	var ctype, pinned, muted int
	var mStatus uint8
	err := s.db.QueryRowContext(ctx,
		`SELECT app_id, user_id, conv_id, conv_type, member_status, membership_version,
		        min_seq, max_seq, has_read_seq, summary_seq,
		        pinned, muted, unread_at_count, last_msg_seq, last_msg_brief, last_msg_time_ms
		 FROM im_user_conversations WHERE app_id = ? AND user_id = ? AND conv_id = ?`,
		normApp, userID, convID,
	).Scan(
		&st.AppID, &st.UserID, &st.ConvID, &ctype, &mStatus, &st.MembershipVersion,
		&st.MinSeq, &st.MaxSeq, &st.HasReadSeq, &st.SummarySeq,
		&pinned, &muted, &st.UnreadAtCount, &st.LastMsgSeq, &st.LastMsgBrief, &st.LastMsgTimeMs,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.UserConvState{}, false, nil
	}
	if err != nil {
		return domain.UserConvState{}, false, err
	}
	st.ConvType = domain.ConvType(ctype)
	st.MemberStatus = domain.MemberStatus(mStatus)
	st.Pinned = pinned != 0
	st.Muted = muted != 0
	return st, true, nil
}

// GetPrivateConvStates 一次 SQL 同时读取单聊双方的会话状态，减少摘要投影的数据库往返。
func (s *ConvStore) GetPrivateConvStates(ctx context.Context, appID string, u1, u2 uint64, convID string) (map[uint64]domain.UserConvState, error) {
	normApp := domain.NormalizeAppID(appID)
	rows, err := s.db.QueryContext(ctx,
		`SELECT app_id, user_id, conv_id, conv_type, member_status, membership_version,
		        min_seq, max_seq, has_read_seq, summary_seq,
		        pinned, muted, unread_at_count, last_msg_seq, last_msg_brief, last_msg_time_ms
		 FROM im_user_conversations WHERE app_id = ? AND conv_id = ? AND user_id IN (?, ?)`,
		normApp, convID, u1, u2,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[uint64]domain.UserConvState, 2)
	for rows.Next() {
		var st domain.UserConvState
		var ctype, pinned, muted int
		var mStatus uint8
		if err := rows.Scan(
			&st.AppID, &st.UserID, &st.ConvID, &ctype, &mStatus, &st.MembershipVersion,
			&st.MinSeq, &st.MaxSeq, &st.HasReadSeq, &st.SummarySeq,
			&pinned, &muted, &st.UnreadAtCount, &st.LastMsgSeq, &st.LastMsgBrief, &st.LastMsgTimeMs,
		); err != nil {
			return nil, err
		}
		st.ConvType = domain.ConvType(ctype)
		st.MemberStatus = domain.MemberStatus(mStatus)
		st.Pinned = pinned != 0
		st.Muted = muted != 0
		out[st.UserID] = st
	}
	return out, rows.Err()
}

// ApplyPrivateSummaryPair 用单条 SQL 同时为单聊双方执行成员级 CAS 摘要更新，将 MySQL 写往返减半。
func (s *ConvStore) ApplyPrivateSummaryPair(ctx context.Context, m1, m2 domain.ConvSummaryMutation) (int64, error) {
	normApp := domain.NormalizeAppID(m1.AppID)
	res, err := s.db.ExecContext(ctx,
		`UPDATE im_user_conversations
		 SET summary_seq = CASE user_id WHEN ? THEN ? ELSE ? END,
		     last_msg_brief = CASE user_id
		       WHEN ? THEN IF(? >= last_msg_seq AND ? > 0, ?, last_msg_brief)
		       ELSE        IF(? >= last_msg_seq AND ? > 0, ?, last_msg_brief)
		     END,
		     last_msg_time_ms = CASE user_id
		       WHEN ? THEN IF(? >= last_msg_seq AND ? > 0, ?, last_msg_time_ms)
		       ELSE        IF(? >= last_msg_seq AND ? > 0, ?, last_msg_time_ms)
		     END,
		     last_msg_seq = CASE user_id
		       WHEN ? THEN IF(? >= last_msg_seq AND ? > 0, ?, last_msg_seq)
		       ELSE        IF(? >= last_msg_seq AND ? > 0, ?, last_msg_seq)
		     END,
		     unread_at_count = unread_at_count + CASE user_id WHEN ? THEN ? ELSE ? END,
		     has_read_seq = GREATEST(has_read_seq, CASE user_id WHEN ? THEN ? ELSE ? END)
		 WHERE app_id = ? AND conv_id = ? AND (
		   (user_id = ? AND summary_seq = ? AND ? > summary_seq AND (? = 0 OR membership_version = ?) AND ? >= min_seq
		    AND ((member_status = 1 AND max_seq = 0) OR (max_seq > 0 AND ? <= max_seq) OR (member_status = 2 AND max_seq = 0 AND ? <= 0)))
		   OR
		   (user_id = ? AND summary_seq = ? AND ? > summary_seq AND (? = 0 OR membership_version = ?) AND ? >= min_seq
		    AND ((member_status = 1 AND max_seq = 0) OR (max_seq > 0 AND ? <= max_seq) OR (member_status = 2 AND max_seq = 0 AND ? <= 0)))
		 )`,
		m1.UserID, m1.TargetSummarySeq, m2.TargetSummarySeq,
		m1.UserID, m1.LastMsgSeq, m1.LastMsgSeq, m1.LastMsgBrief, m2.LastMsgSeq, m2.LastMsgSeq, m2.LastMsgBrief,
		m1.UserID, m1.LastMsgSeq, m1.LastMsgSeq, m1.LastMsgTimeMs, m2.LastMsgSeq, m2.LastMsgSeq, m2.LastMsgTimeMs,
		m1.UserID, m1.LastMsgSeq, m1.LastMsgSeq, m1.LastMsgSeq, m2.LastMsgSeq, m2.LastMsgSeq, m2.LastMsgSeq,
		m1.UserID, m1.MentionDelta, m2.MentionDelta,
		m1.UserID, m1.AdvanceSenderRead, m2.AdvanceSenderRead,
		normApp, m1.ConvID,
		m1.UserID, m1.FromSummarySeq, m1.TargetSummarySeq, m1.MembershipVersion, m1.MembershipVersion, m1.TargetSummarySeq, m1.TargetSummarySeq, m1.TargetSummarySeq,
		m2.UserID, m2.FromSummarySeq, m2.TargetSummarySeq, m2.MembershipVersion, m2.MembershipVersion, m2.TargetSummarySeq, m2.TargetSummarySeq, m2.TargetSummarySeq,
	)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// ApplyConvSummary 执行成员级 CAS 条件摘要更新（绝不修改 min_seq / max_seq / member_status / membership_version）：
//   - 通过 summary_seq == FromSummarySeq 且 TargetSummarySeq > summary_seq 保证同一成员的摘要严格单调、幂等不重复累加 unread_at_count；
//   - 通过可选 membership_version 校验与 min_seq/max_seq/member_status 边界条件，彻底拦截退群后或重入群前的迟到摘要任务。
func (s *ConvStore) ApplyConvSummary(ctx context.Context, mut domain.ConvSummaryMutation) (bool, error) {
	normApp := domain.NormalizeAppID(mut.AppID)
	// WHERE 即成员级 CAS：以 summary_seq == FromSummarySeq 准入且目标值严格递增，保证幂等不双计；
	// 再叠加 membership_version 与 min/max_seq/member_status 边界，拦截退群/重入群前的迟到投影。
	// 注意 SET 子句中 last_msg_brief/time_ms 必须在 last_msg_seq 之前引用原 last_msg_seq 做比较，避免同语句顺序求值覆盖判断条件
	const updateSQL = `UPDATE im_user_conversations
		 SET summary_seq     = ?,
		     last_msg_brief  = IF(? >= last_msg_seq AND ? > 0, ?, last_msg_brief),
		     last_msg_time_ms= IF(? >= last_msg_seq AND ? > 0, ?, last_msg_time_ms),
		     last_msg_seq    = IF(? >= last_msg_seq AND ? > 0, ?, last_msg_seq),
		     unread_at_count = unread_at_count + ?,
		     has_read_seq    = GREATEST(has_read_seq, ?)
		 WHERE app_id = ? AND user_id = ? AND conv_id = ?
		   AND summary_seq = ?
		   AND ? > summary_seq
		   AND (? = 0 OR membership_version = ?)
		   AND ? >= min_seq
		   AND (
		     (member_status = 1 AND max_seq = 0)
		     OR (max_seq > 0 AND ? <= max_seq)
		     OR (member_status = 2 AND max_seq = 0 AND ? <= 0)
		   )`
	execUpdate := func() (bool, error) {
		res, err := s.db.ExecContext(ctx, updateSQL,
			mut.TargetSummarySeq,
			mut.LastMsgSeq, mut.LastMsgSeq, mut.LastMsgBrief,
			mut.LastMsgSeq, mut.LastMsgSeq, mut.LastMsgTimeMs,
			mut.LastMsgSeq, mut.LastMsgSeq, mut.LastMsgSeq,
			mut.MentionDelta,
			mut.AdvanceSenderRead,
			normApp, mut.UserID, mut.ConvID,
			mut.FromSummarySeq,
			mut.TargetSummarySeq,
			mut.MembershipVersion, mut.MembershipVersion,
			mut.TargetSummarySeq,
			mut.TargetSummarySeq,
			mut.TargetSummarySeq,
		)
		if err != nil {
			return false, err
		}
		n, _ := res.RowsAffected()
		return n > 0, nil
	}
	applied, err := execUpdate()
	if err != nil || applied {
		return applied, err
	}
	// 单聊允许在首次推送摘要时懒初始化用户会话行；仅当首轮 UPDATE 未命中时兜底补行再试，避免常规热路径多一次写入。
	if mut.ConvType == domain.ConvTypePrivate && mut.FromSummarySeq == 0 {
		res, insErr := s.db.ExecContext(ctx,
			`INSERT IGNORE INTO im_user_conversations
			 (app_id, user_id, conv_id, conv_type, member_status, membership_version)
			 VALUES (?, ?, ?, ?, 1, 1)`,
			normApp, mut.UserID, mut.ConvID, int(domain.ConvTypePrivate),
		)
		if insErr == nil {
			if inserted, _ := res.RowsAffected(); inserted > 0 {
				return execUpdate()
			}
		}
	}
	return false, nil
}

// ListUserConvsPage 按 conv_id 字典序游标分页查询指定用户的会话状态列表。
//
// afterConvID 是上一页最后一行的 conv_id，WHERE conv_id > ? 保证翻页不重不漏；
// 排序键与主键前缀 (app_id, user_id, conv_id) 一致，可直接命中索引有序扫描。
func (s *ConvStore) ListUserConvsPage(ctx context.Context, appID string, userID uint64, afterConvID string, limit int) ([]domain.UserConvState, error) {
	normApp := domain.NormalizeAppID(appID)
	rows, err := s.db.QueryContext(ctx,
		`SELECT app_id, user_id, conv_id, conv_type, member_status, membership_version,
		        min_seq, max_seq, has_read_seq, summary_seq,
		        pinned, muted, unread_at_count, last_msg_seq, last_msg_brief, last_msg_time_ms
		 FROM im_user_conversations
		 WHERE app_id = ? AND user_id = ? AND conv_id > ?
		 ORDER BY conv_id LIMIT ?`,
		normApp, userID, afterConvID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []domain.UserConvState
	for rows.Next() {
		var st domain.UserConvState
		var ctype, pinned, muted int
		var mStatus uint8
		if err := rows.Scan(
			&st.AppID, &st.UserID, &st.ConvID, &ctype, &mStatus, &st.MembershipVersion,
			&st.MinSeq, &st.MaxSeq, &st.HasReadSeq, &st.SummarySeq,
			&pinned, &muted, &st.UnreadAtCount, &st.LastMsgSeq, &st.LastMsgBrief, &st.LastMsgTimeMs,
		); err != nil {
			return nil, err
		}
		st.ConvType = domain.ConvType(ctype)
		st.MemberStatus = domain.MemberStatus(mStatus)
		st.Pinned = pinned != 0
		st.Muted = muted != 0
		out = append(out, st)
	}
	return out, rows.Err()
}

// UpdateHasReadSeq 在单事务内单调推进用户已读游标 has_read_seq，并同步清空未读 `@` 计数与稀疏 `@` 索引记录；
// 若指定了 membershipVersion，则先通过 SELECT ... FOR UPDATE 强校验成员代数，防止跨退群/重入群误推进。
func (s *ConvStore) UpdateHasReadSeq(ctx context.Context, appID string, userID uint64, convID string,
	membershipVersion uint64, readSeq int64,
) (domain.UserConvState, error) {
	normApp := domain.NormalizeAppID(appID)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return domain.UserConvState{}, err
	}
	defer tx.Rollback()

	// 若调用方携带期望成员代数，加行锁核验其未发生变化
	if membershipVersion != 0 {
		var version uint64
		err := tx.QueryRowContext(ctx,
			"SELECT membership_version FROM im_user_conversations WHERE app_id = ? AND user_id = ? AND conv_id = ? FOR UPDATE",
			normApp, userID, convID,
		).Scan(&version)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && version != membershipVersion) {
			return domain.UserConvState{}, domain.ErrMembershipChanged
		}
		if err != nil {
			return domain.UserConvState{}, err
		}
	}
	ctype := domain.ConvTypeUnspecified
	switch {
	case strings.HasPrefix(convID, "p:"):
		ctype = domain.ConvTypePrivate
	case strings.HasPrefix(convID, "g:"):
		ctype = domain.ConvTypeGroup
	case strings.HasPrefix(convID, "c:"):
		ctype = domain.ConvTypeChannel
	}
	// 单调推进 has_read_seq，且仅当新已读水位不小于原水位时清零 unread_at_count
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO im_user_conversations (app_id, user_id, conv_id, conv_type, member_status, membership_version, has_read_seq, unread_at_count)
		 VALUES (?, ?, ?, ?, 1, 1, ?, 0)
		 ON DUPLICATE KEY UPDATE
		  unread_at_count = IF(VALUES(has_read_seq) >= has_read_seq, 0, unread_at_count),
		  has_read_seq = GREATEST(has_read_seq, VALUES(has_read_seq))`,
		normApp, userID, convID, int(ctype), readSeq,
	); err != nil {
		return domain.UserConvState{}, err
	}
	// 同步清理大群稀疏 `@` 索引表中已被覆盖的提及记录
	if _, err := tx.ExecContext(ctx,
		"DELETE FROM im_conv_mentions WHERE app_id = ? AND user_id = ? AND conv_id = ? AND seq <= ?",
		normApp, userID, convID, readSeq,
	); err != nil {
		return domain.UserConvState{}, err
	}
	if err := tx.Commit(); err != nil {
		return domain.UserConvState{}, err
	}
	st, _, err := s.GetUserConvState(ctx, normApp, userID, convID)
	if err == nil && membershipVersion != 0 && st.MembershipVersion != membershipVersion {
		return domain.UserConvState{}, domain.ErrMembershipChanged
	}
	return st, err
}

// RecordMentions 为大群纯读扩散场景幂等写入稀疏 `@` 提及索引记录（im_conv_mentions）。
//
// 主键 (app_id, user_id, conv_id, seq) 天然去重，配合 INSERT IGNORE 可安全重放；
// seq<=0 或空 userIDs 直接返回，避免无意义写入与索引污染。
func (s *ConvStore) RecordMentions(ctx context.Context, appID, convID string, seq int64, userIDs []uint64) error {
	if seq <= 0 || len(userIDs) == 0 {
		return nil
	}
	normApp := domain.NormalizeAppID(appID)
	for _, uid := range userIDs {
		if uid == 0 {
			continue
		}
		if _, err := s.db.ExecContext(ctx,
			`INSERT IGNORE INTO im_conv_mentions (app_id, user_id, conv_id, seq) VALUES (?, ?, ?, ?)`,
			normApp, uid, convID, seq,
		); err != nil {
			return err
		}
	}
	return nil
}

// CountUnreadMentions 统计指定用户在 (afterSeq, untilSeq] 区间内的未读 `@` 提及条数。
//
// 左开右闭与 has_read_seq 语义对齐：已读水位 afterSeq 本身的提及不再计未读；
// untilSeq<=afterSeq 时区间为空，直接返回 0 省一次查询。
func (s *ConvStore) CountUnreadMentions(ctx context.Context, appID string, userID uint64, convID string, afterSeq, untilSeq int64) (int32, error) {
	if untilSeq <= afterSeq {
		return 0, nil
	}
	normApp := domain.NormalizeAppID(appID)
	var cnt int32
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM im_conv_mentions WHERE app_id = ? AND user_id = ? AND conv_id = ? AND seq > ? AND seq <= ?`,
		normApp, userID, convID, afterSeq, untilSeq,
	).Scan(&cnt)
	return cnt, err
}
