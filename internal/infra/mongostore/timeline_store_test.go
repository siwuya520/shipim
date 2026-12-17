// MongoDB 时间线存储拓扑校验测试：验证 standalone mongod 被显式拒绝、副本集与 mongos 路由被接受。
// 纯函数校验，无需真实 MongoDB。
package mongostore_test

import (
	"errors"
	"testing"

	"github.com/shipim/shipim/internal/domain"
	"github.com/shipim/shipim/internal/infra/mongostore"
)

// TestStandaloneFallbackExplicitlyRejected 验证硬性验收约束：
// MongoDB 未开启副本集或分片路由时直接返回 ErrTransactionsUnsupported，严禁静默降级为非事务单文档更新。
func TestStandaloneFallbackExplicitlyRejected(t *testing.T) {
	if err := mongostore.CheckTopologySupportsTransactions("", ""); !errors.Is(err, domain.ErrTransactionsUnsupported) {
		t.Fatalf("expected ErrTransactionsUnsupported for standalone mongod, got %v", err)
	}
	if err := mongostore.CheckTopologySupportsTransactions("rs0", ""); err != nil {
		t.Fatalf("expected single-node or HA replica set (rs0) to pass, got %v", err)
	}
	if err := mongostore.CheckTopologySupportsTransactions("", "isdbgrid"); err != nil {
		t.Fatalf("expected mongos router (isdbgrid) to pass, got %v", err)
	}
}
