package domain

import (
	"context"
	"errors"
	"strings"
)

var (
	ErrGuildNotPrepared = errors.New("prepare guild first")
	ErrGuildNotReady    = errors.New("guild routing is not ready")
)

type GuildCommand struct {
	ConvKey
	EventID               string `json:"event_id"`
	Action                string `json:"action"`
	UserID                uint64 `json:"user_id,omitempty"`
	ExpectedMemberVersion uint64 `json:"expected_member_version,omitempty"` // assigned by Worker for activation
}

func (k ConvKey) ValidGuild() bool {
	return k.AppID != "" && k.AppID == strings.TrimSpace(k.AppID) && len(k.AppID) <= 64 &&
		strings.HasPrefix(k.ConvID, "g:") && len(k.ConvID) > 2 && len(k.ConvID) <= 98 &&
		!strings.ContainsAny(k.AppID+k.ConvID, "|\x00")
}

func (c GuildCommand) Validate() error {
	if !c.ConvKey.ValidGuild() || c.EventID == "" || len(c.EventID) > 128 {
		return errors.New("invalid guild or event ID")
	}
	switch c.Action {
	case "prepare", "activate", "deactivate":
		if c.UserID == 0 {
			return nil
		}
	case "join", "leave":
		if c.UserID != 0 {
			return nil
		}
	}
	return errors.New("invalid guild action or user")
}

// Revision orders applied commands, including mode switches with identical member versions.
type GuildCommit struct {
	Action        string `bson:"-"`
	UserID        uint64 `bson:"-"`
	Revision      int64  `bson:"revision"`
	MemberVersion uint64 `bson:"member_version"`
	Boundary      int64  `bson:"boundary"`
	Hot           bool   `bson:"hot"`
	Rejected      string `bson:"-"`
}

type GuildRoster struct {
	ConvKey
	Version uint64
	Members map[uint64]int64 // uid -> exclusive join sequence
}

type GuildCatalogEntry struct {
	ConvKey
	Version uint64
}

type GuildStore interface {
	GuildRosterSource
	GuildChangeSource
	ApplyGuildCommand(context.Context, GuildCommand, ConvHeadMeta) (GuildCommit, error)
	GuildEvent(context.Context, ConvKey, string) (GuildCommit, bool, error)
}
type GuildTimeline interface {
	SetGuildCommit(context.Context, ConvKey, uint64, GuildCommit) error
}

type GuildRosterSource interface {
	GuildCatalog(context.Context) ([]GuildCatalogEntry, error)
	GuildRoster(context.Context, ConvKey, []uint64) (GuildRoster, error)
}

type GuildRouteUpdate struct {
	ConvKey
	GatewayID     string
	BootID        string
	Epoch         int64
	Sequence      int64
	Present       bool
	MemberVersion uint64 // installed roster version (zero while draining)
}

type GuildDirectory interface {
	GuildRegistrar
	GuildGateways(context.Context, ConvKey) ([]string, error)
	GuildReadyGateways(context.Context, ConvKey, uint64) ([]string, error)
}

type GuildRegistrar interface {
	OpenGuildGateway(context.Context, string, string) (int64, error)
	UpdateGuildRoute(context.Context, GuildRouteUpdate) error
}

type GuildBatch struct {
	ConvKey
	Version  uint64
	Messages []Message
}

type GuildPusher interface {
	PushGuild(context.Context, GuildBatch) error
}

// A complete delta names every UID whose membership changed in (from,to].
type GuildChanges struct {
	Complete bool
	UserIDs  []uint64
}

type GuildChangeSource interface {
	GuildChanges(context.Context, ConvKey, uint64, uint64) (GuildChanges, error)
}
