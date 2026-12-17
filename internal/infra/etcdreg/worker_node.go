package etcdreg

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	workerNodeTTL     = 10 // seconds
	workerNodeRenew   = 3 * time.Second
	workerNodeTimeout = 2 * time.Second
)

// WorkerNodeLease reserves a Snowflake node ID for the lifetime of one MsgCore process.
type WorkerNodeLease struct {
	ctx      context.Context
	deadline atomic.Pointer[time.Time]
	release  func()
}

// ClaimWorkerNode atomically claims a node ID across all MsgCore service IDs in this cluster.
func (r *Registry) ClaimWorkerNode(ctx context.Context, nodeID int64, svcID string) (*WorkerNodeLease, error) {
	key := fmt.Sprintf("%ssnowflake/worker/%d", ServicesPrefix, nodeID)
	started := time.Now()
	request, cancel := context.WithTimeout(ctx, workerNodeTimeout)
	defer cancel()
	grant, err := r.cli.Grant(request, workerNodeTTL)
	if err != nil {
		return nil, err
	}
	revoke := func() {
		cleanup, stop := context.WithTimeout(context.Background(), workerNodeTimeout)
		defer stop()
		_, _ = r.cli.Revoke(cleanup, grant.ID)
	}
	claimed, err := r.cli.Txn(request).
		If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, svcID, clientv3.WithLease(grant.ID))).Commit()
	if err != nil {
		revoke()
		return nil, err
	}
	if !claimed.Succeeded {
		revoke()
		return nil, fmt.Errorf("Snowflake node ID %d is already in use", nodeID)
	}

	lifetime, stop := context.WithCancel(ctx)
	lease := &WorkerNodeLease{ctx: lifetime}
	lease.setDeadline(started, grant.TTL)
	if !lease.Valid() {
		stop()
		revoke()
		return nil, fmt.Errorf("could not establish a valid lease for Snowflake node ID %d", nodeID)
	}
	done := make(chan struct{})
	lease.release = func() {
		stop()
		<-done
		revoke()
	}
	go func() {
		defer close(done)
		defer stop()
		timer := time.NewTimer(workerNodeRenew)
		defer timer.Stop()
		for {
			select {
			case <-lifetime.Done():
				return
			case <-timer.C:
			}
			if !lease.Valid() {
				return
			}
			started := time.Now()
			renew, cancel := context.WithTimeout(lifetime, workerNodeTimeout)
			response, err := r.cli.KeepAliveOnce(renew, grant.ID)
			cancel()
			if err != nil {
				if lifetime.Err() == nil {
					log.Printf("etcd: renew Snowflake node ID %d: %v", nodeID, err)
				}
				return
			}
			lease.setDeadline(started, response.TTL)
			if !lease.Valid() {
				return
			}
			timer.Reset(workerNodeRenew)
		}
	}()
	return lease, nil
}

func (l *WorkerNodeLease) setDeadline(started time.Time, ttl int64) {
	// Measure from before the RPC, using the local monotonic clock. Leave one
	// second so a stalled process stops using the ID before etcd can reassign it.
	deadline := started.Add(time.Duration(ttl-1) * time.Second)
	l.deadline.Store(&deadline)
}

// Valid reports whether the process may use newly generated IDs.
func (l *WorkerNodeLease) Valid() bool {
	return l.ctx.Err() == nil && time.Now().Before(*l.deadline.Load())
}

// Done closes when the lease can no longer be renewed or shutdown begins.
func (l *WorkerNodeLease) Done() <-chan struct{} { return l.ctx.Done() }

// Release stops renewal and releases the node ID after the RPC server has drained.
func (l *WorkerNodeLease) Release() { l.release() }
