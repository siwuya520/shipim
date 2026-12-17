package rpcx

import (
	"context"
	"errors"

	"github.com/shipim/shipim/internal/domain"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type GuildEmpty struct{}
type GuildReceipt struct {
	Recorded bool
	Applied  bool
	Result   domain.GuildCommit
}

type GuildEventRequest struct {
	domain.ConvKey
	EventID string
}

type GuildRosterRequest struct {
	domain.ConvKey
	UserIDs []uint64
}

type GuildCatalogReply struct{ Guilds []domain.GuildCatalogEntry }
type GuildBoot struct{ GatewayID, BootID string }
type GuildEpoch struct{ Epoch int64 }

func (s *workerServerImpl) SubmitGuild(ctx context.Context, c *domain.GuildCommand) (*GuildReceipt, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	receipt, err := s.GuildEvent(ctx, &GuildEventRequest{c.ConvKey, c.EventID})
	if err != nil {
		return nil, err
	}
	if receipt.Recorded {
		if receipt.Result.Action != c.Action || receipt.Result.UserID != c.UserID {
			return nil, errors.New("event ID conflict")
		}
		if receipt.Result.Rejected != "" {
			return receipt, errors.New(receipt.Result.Rejected)
		}
		return receipt, nil
	}
	if c.Action == "activate" {
		if s.disp == nil {
			return nil, errors.New("dispatcher unavailable")
		}
		db, err := s.msgSvc.GuildStore()
		if err != nil {
			return nil, err
		}
		roster, err := db.GuildRoster(ctx, c.ConvKey, nil)
		if errors.Is(err, domain.ErrGuildNotPrepared) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		if err != nil {
			return nil, err
		}
		if err := s.disp.CheckGuildReadiness(ctx, c.ConvKey, roster.Version); err != nil {
			if errors.Is(err, domain.ErrGuildNotReady) {
				return nil, status.Error(codes.FailedPrecondition, err.Error())
			}
			return nil, err
		}
		c.ExpectedMemberVersion = roster.Version
	}
	err = s.msgSvc.PublishGuildCommand(ctx, *c)
	return &GuildReceipt{}, err
}

func (s *workerServerImpl) GuildEvent(ctx context.Context, q *GuildEventRequest) (*GuildReceipt, error) {
	db, err := s.msgSvc.GuildStore()
	if err != nil {
		return nil, err
	}
	r, ok, err := db.GuildEvent(ctx, q.ConvKey, q.EventID)
	receipt := &GuildReceipt{Recorded: ok, Result: r}
	if err != nil || !ok || r.Rejected != "" {
		return receipt, err
	}
	revision, err := s.msgSvc.GuildRevision(ctx, q.ConvKey)
	receipt.Applied = revision >= r.Revision
	return receipt, err
}

func (s *workerServerImpl) GuildCatalog(ctx context.Context, _ *GuildEmpty) (*GuildCatalogReply, error) {
	guilds, err := s.msgSvc.GuildCatalog(ctx)
	return &GuildCatalogReply{guilds}, err
}

func (s *workerServerImpl) GuildRoster(ctx context.Context, q *GuildRosterRequest) (*domain.GuildRoster, error) {
	r, err := s.msgSvc.GuildRoster(ctx, q.ConvKey, q.UserIDs)
	return &r, err
}

func (s *stateServerImpl) OpenGuildGateway(ctx context.Context, b *GuildBoot) (*GuildEpoch, error) {
	ep, err := s.st.OpenGuildGateway(ctx, b.GatewayID, b.BootID)
	return &GuildEpoch{ep}, err
}

func (s *stateServerImpl) UpdateGuildRoute(ctx context.Context, u *domain.GuildRouteUpdate) (*GuildEmpty, error) {
	return &GuildEmpty{}, s.st.UpdateGuildRoute(ctx, *u)
}

func (s *gatewayServerImpl) PushGuild(ctx context.Context, b *domain.GuildBatch) (*GuildEmpty, error) {
	return &GuildEmpty{}, s.gw.PushGuild(ctx, *b)
}

func guildCall(ctx context.Context, cc *grpc.ClientConn, service, method string, req, resp any) error {
	call, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
	defer cancel()
	return cc.Invoke(call, "/"+service+"/"+method, req, resp)
}

func (c *GatewayClient) PushGuild(ctx context.Context, b domain.GuildBatch) error {
	return guildCall(ctx, c.cc, gatewayServiceName, "PushGuild", &b, &GuildEmpty{})
}

func (c *WorkerClient) SubmitGuild(ctx context.Context, cmd domain.GuildCommand) error {
	return guildCall(ctx, c.cc, workerServiceName, "SubmitGuild", &cmd, &GuildReceipt{})
}

func (c *WorkerClient) GuildEvent(ctx context.Context, k domain.ConvKey, id string) (GuildReceipt, error) {
	var r GuildReceipt
	err := guildCall(ctx, c.cc, workerServiceName, "GuildEvent", &GuildEventRequest{k, id}, &r)
	return r, err
}

func (r *WorkerRouterClient) guildRead(ctx context.Context, key, method string, req, resp any) error {
	err := errors.New("no worker instance available")
	for _, c := range r.orderedCandidates("", key) {
		err = guildCall(ctx, c.cc, workerServiceName, method, req, resp)
		if err == nil || ctx.Err() != nil {
			break
		}
	}
	return err
}

func (r *WorkerRouterClient) GuildCatalog(ctx context.Context) ([]domain.GuildCatalogEntry, error) {
	var res GuildCatalogReply
	err := r.guildRead(ctx, "", "GuildCatalog", &GuildEmpty{}, &res)
	return res.Guilds, err
}

func (r *WorkerRouterClient) GuildRoster(ctx context.Context, k domain.ConvKey, uids []uint64) (domain.GuildRoster, error) {
	var res domain.GuildRoster
	err := r.guildRead(ctx, k.String(), "GuildRoster", &GuildRosterRequest{k, uids}, &res)
	return res, err
}

func (f *FailoverStateClient) guildCall(ctx context.Context, method string, req, resp any) error {
	err := errors.New("no state instance available")
	for _, c := range f.snapshotClients() {
		err = guildCall(ctx, c.cc, stateServiceName, method, req, resp)
		if err == nil || ctx.Err() != nil {
			break
		}
	}
	return err
}

func (f *FailoverStateClient) OpenGuildGateway(ctx context.Context, id, boot string) (int64, error) {
	var r GuildEpoch
	err := f.guildCall(ctx, "OpenGuildGateway", &GuildBoot{id, boot}, &r)
	return r.Epoch, err
}

func (f *FailoverStateClient) UpdateGuildRoute(ctx context.Context, u domain.GuildRouteUpdate) error {
	return f.guildCall(ctx, "UpdateGuildRoute", &u, &GuildEmpty{})
}

type GuildChangesRequest struct {
	domain.ConvKey
	From, To uint64
}

func (s *workerServerImpl) GuildChanges(ctx context.Context, q *GuildChangesRequest) (*domain.GuildChanges, error) {
	r, err := s.msgSvc.GuildChanges(ctx, q.ConvKey, q.From, q.To)
	return &r, err
}

func (r *WorkerRouterClient) GuildChanges(ctx context.Context, k domain.ConvKey, from, to uint64) (domain.GuildChanges, error) {
	var res domain.GuildChanges
	err := r.guildRead(ctx, k.String(), "GuildChanges", &GuildChangesRequest{k, from, to}, &res)
	return res, err
}

func (c *WorkerClient) GuildCatalog(ctx context.Context) ([]domain.GuildCatalogEntry, error) {
	var res GuildCatalogReply
	err := guildCall(ctx, c.cc, workerServiceName, "GuildCatalog", &GuildEmpty{}, &res)
	return res.Guilds, err
}
func (c *WorkerClient) GuildRoster(ctx context.Context, k domain.ConvKey, ids []uint64) (domain.GuildRoster, error) {
	var res domain.GuildRoster
	err := guildCall(ctx, c.cc, workerServiceName, "GuildRoster", &GuildRosterRequest{k, ids}, &res)
	return res, err
}
func (c *WorkerClient) GuildChanges(ctx context.Context, k domain.ConvKey, from, to uint64) (domain.GuildChanges, error) {
	var res domain.GuildChanges
	err := guildCall(ctx, c.cc, workerServiceName, "GuildChanges", &GuildChangesRequest{k, from, to}, &res)
	return res, err
}
func (c *StateCallbackClient) OpenGuildGateway(ctx context.Context, id, boot string) (int64, error) {
	var res GuildEpoch
	err := guildCall(ctx, c.cc, stateServiceName, "OpenGuildGateway", &GuildBoot{id, boot}, &res)
	return res.Epoch, err
}
func (c *StateCallbackClient) UpdateGuildRoute(ctx context.Context, u domain.GuildRouteUpdate) error {
	return guildCall(ctx, c.cc, stateServiceName, "UpdateGuildRoute", &u, &GuildEmpty{})
}
