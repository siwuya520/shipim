package mysqlstore

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/shipim/shipim/internal/domain"
)

func TestRealGroupSendAccessAndRoutingThreshold(t *testing.T) {
	if os.Getenv("SHIPIM_REAL_INFRA") != "1" {
		t.Skip("requires the isolated MySQL test stack")
	}
	ctx := t.Context()
	store, err := NewConvStore(ctx, os.Getenv("SHIPIM_MYSQL_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	const app = "group-read-test"
	groupID := fmt.Sprintf("group-%d", time.Now().UnixNano())
	members := make([]uint64, 200)
	for i := range members {
		members[i] = uint64(i + 1)
	}
	group, err := store.CreateOrUpdateGroup(ctx, app, groupID, members, 0)
	if err != nil {
		t.Fatal(err)
	}
	checkHeader := func(threshold int, mode domain.DiffusionMode, needsUpgrade bool) {
		t.Helper()
		h, ok, err := store.GetGroupHeader(ctx, app, group.ConvID, threshold)
		if err != nil || !ok || h.DiffusionMode != mode || h.NeedsReadUpgrade != needsUpgrade {
			t.Fatalf("threshold=%d: header=%+v, found=%v, err=%v", threshold, h, ok, err)
		}
	}
	checkAccess := func(tenant string, uid uint64, exists, member, muted bool) {
		t.Helper()
		a, ok, err := store.GetGroupSendAccess(ctx, tenant, group.ConvID, uid)
		if err != nil || ok != exists || a.IsMember != member || a.MutedAll != muted || (ok && a.AppID != tenant) {
			t.Fatalf("tenant=%s uid=%d: access=%+v, found=%v, err=%v", tenant, uid, a, ok, err)
		}
	}
	checkHeader(200, domain.DiffusionWrite, false)
	checkAccess(app, 201, true, false, false)
	checkAccess("other-tenant", 1, false, false, false)
	if _, err := store.AddGroupMember(ctx, app, groupID, 201, 0); err != nil {
		t.Fatal(err)
	}
	checkHeader(200, domain.DiffusionWrite, true)
	checkHeader(0, domain.DiffusionWrite, false)
	checkAccess(app, 201, true, true, false)
	if _, err := store.UpgradeGroupDiffusionMode(ctx, app, group.ConvID, 1); err != nil {
		t.Fatal(err)
	}
	checkHeader(200, domain.DiffusionRead, false)
	if _, err := store.db.ExecContext(ctx, "UPDATE im_groups SET muted_all=1 WHERE app_id=? AND conv_id=?", app, group.ConvID); err != nil {
		t.Fatal(err)
	}
	checkAccess(app, 201, true, true, true)
	leave, err := store.ApplyGuildCommand(ctx, domain.GuildCommand{
		ConvKey: domain.NewConvKey(app, group.ConvID), EventID: "leave-201", Action: "leave", UserID: 201,
	}, domain.ConvHeadMeta{ReadableSeq: 1})
	if err != nil || leave.Rejected != "" || leave.Boundary != 1 || leave.Hot {
		t.Fatalf("leave without hot preparation: %+v, err=%v", leave, err)
	}
	checkAccess(app, 201, true, false, true)
	checkHeader(200, domain.DiffusionRead, false)
}
