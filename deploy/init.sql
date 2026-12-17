-- ShipIM MySQL schema: Multi-tenant Account mapping, Group membership with monotonic MemberVersion & MembershipVersion,
-- One-way DiffusionMode upgrade, CAS summary projection, and sparse large-group @mention index.

CREATE TABLE IF NOT EXISTS im_accounts (
    user_id    BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    app_id     VARCHAR(64)     NOT NULL,
    partner    VARCHAR(64)     NOT NULL,
    pid        VARCHAR(128)    NOT NULL,
    created_at BIGINT          NOT NULL,
    PRIMARY KEY (user_id),
    UNIQUE KEY uk_app_partner_pid (app_id, partner, pid)
) ENGINE=InnoDB AUTO_INCREMENT=10001 DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS im_groups (
    app_id          VARCHAR(64)      NOT NULL,
    conv_id         VARCHAR(128)     NOT NULL,
    group_id        VARCHAR(96)      NOT NULL,
    member_version  BIGINT UNSIGNED  NOT NULL DEFAULT 1,
    muted_all       TINYINT(1)       NOT NULL DEFAULT 0,
    diffusion_mode  TINYINT UNSIGNED NOT NULL DEFAULT 1 COMMENT '1=write diffusion, 2=read diffusion (one-way upgrade)',
    mode_switch_seq BIGINT           NOT NULL DEFAULT 0,
    created_at      BIGINT           NOT NULL,
    updated_at      BIGINT           NOT NULL,
    PRIMARY KEY (app_id, conv_id),
    INDEX idx_app_group (app_id, group_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS im_group_members (
    app_id             VARCHAR(64)     NOT NULL,
    conv_id            VARCHAR(128)    NOT NULL,
    user_id            BIGINT UNSIGNED NOT NULL,
    join_min_seq       BIGINT          NOT NULL DEFAULT 0,
    membership_version BIGINT UNSIGNED NOT NULL DEFAULT 1,
    role               TINYINT         NOT NULL DEFAULT 0,
    joined_at          BIGINT          NOT NULL,
    PRIMARY KEY (app_id, conv_id, user_id),
    INDEX idx_user_groups (app_id, user_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS im_user_conversations (
    app_id             VARCHAR(64)      NOT NULL,
    user_id            BIGINT UNSIGNED  NOT NULL,
    conv_id            VARCHAR(128)     NOT NULL,
    conv_type          TINYINT          NOT NULL,
    member_status      TINYINT UNSIGNED NOT NULL DEFAULT 1 COMMENT '1=active, 2=left',
    membership_version BIGINT UNSIGNED  NOT NULL DEFAULT 1,
    min_seq            BIGINT           NOT NULL DEFAULT 0,
    max_seq            BIGINT           NOT NULL DEFAULT 0,
    has_read_seq       BIGINT           NOT NULL DEFAULT 0,
    summary_seq        BIGINT           NOT NULL DEFAULT 0,
    pinned             TINYINT(1)       NOT NULL DEFAULT 0,
    muted              TINYINT(1)       NOT NULL DEFAULT 0,
    unread_at_count    INT              NOT NULL DEFAULT 0,
    last_msg_seq       BIGINT           NOT NULL DEFAULT 0,
    last_msg_brief     VARCHAR(128)     NOT NULL DEFAULT '',
    last_msg_time_ms   BIGINT           NOT NULL DEFAULT 0,
    PRIMARY KEY (app_id, user_id, conv_id),
    INDEX idx_user_sort (app_id, user_id, pinned, last_msg_time_ms)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS im_conv_mentions (
    app_id  VARCHAR(64)     NOT NULL,
    user_id BIGINT UNSIGNED NOT NULL,
    conv_id VARCHAR(128)    NOT NULL,
    seq     BIGINT          NOT NULL,
    PRIMARY KEY (app_id, user_id, conv_id, seq)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS im_hot_guilds (
 app_id VARCHAR(64) NOT NULL, conv_id VARCHAR(128) NOT NULL,
 prepared BOOLEAN NOT NULL, hot BOOLEAN NOT NULL,
 PRIMARY KEY (app_id,conv_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS im_guild_events (
 revision BIGINT NOT NULL AUTO_INCREMENT, app_id VARCHAR(64) NOT NULL, conv_id VARCHAR(128) NOT NULL,
 event_id VARBINARY(128) NOT NULL, action VARCHAR(16) NOT NULL, user_id BIGINT UNSIGNED NOT NULL,
 member_version BIGINT UNSIGNED NOT NULL, boundary_seq BIGINT NOT NULL, hot BOOLEAN NOT NULL,
 rejected VARCHAR(80) NOT NULL DEFAULT '',
 PRIMARY KEY(revision), UNIQUE KEY uk_guild_event(app_id,conv_id,event_id),
 INDEX idx_guild_version(app_id,conv_id,member_version,revision)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
