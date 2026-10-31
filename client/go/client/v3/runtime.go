package clientv3

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	native "github.com/13eholder/KubeMeta/client/api/kubemeta"
	rpctypes "github.com/13eholder/KubeMeta/client/api/v3/v3rpc/rpctypes"
	"github.com/13eholder/KubeMeta/client/internal/compat"
)

const (
	discoveryTimeout     = 5 * time.Second
	defaultUnaryAttempts = 3
	defaultBackoff       = 50 * time.Millisecond
)

var errClientClosed = errors.New("clientv3: client is closed")

type routed interface {
	RouteKey() []byte
	CoveredBy(start, end []byte) bool
}

type regionRoute struct {
	regionID uint64
	start    []byte
	end      []byte
	epoch    *native.RegionEpoch
	storeID  uint64
	leader   bool
}

type storeTarget struct {
	address string
	seq     uint64
	conn    *grpc.ClientConn
}

type routeCache struct {
	mu      sync.Mutex
	next    uint64
	applied map[uint64]uint64
	routes  []*regionRoute
}

func newRouteCache() *routeCache {
	return &routeCache{applied: make(map[uint64]uint64)}
}

func (rc *routeCache) nextSeq() uint64 {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.next++
	return rc.next
}

func (rc *routeCache) put(route *regionRoute, seq uint64) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if applied, ok := rc.applied[route.regionID]; ok && seq <= applied {
		return
	}
	rc.applied[route.regionID] = seq
	for i, cached := range rc.routes {
		if cached.regionID == route.regionID {
			rc.routes[i] = route
			return
		}
	}
	rc.routes = append(rc.routes, route)
}

func (rc *routeCache) applyLeaderHint(used *regionRoute, storeID uint64) bool {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	for i, cached := range rc.routes {
		if cached.regionID != used.regionID {
			continue
		}
		if cached != used {
			return false
		}
		updated := *used
		updated.leader = true
		updated.storeID = storeID
		rc.routes[i] = &updated
		return true
	}
	return false
}

func (rc *routeCache) lookup(key []byte) (*regionRoute, bool) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	for _, route := range rc.routes {
		if bytes.Compare(key, route.start) < 0 {
			continue
		}
		if len(route.end) != 0 && bytes.Compare(key, route.end) >= 0 {
			continue
		}
		if route.leader {
			return route, true
		}
	}
	return nil, false
}

func (rc *routeCache) invalidate(regionID uint64) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	for i, cached := range rc.routes {
		if cached.regionID == regionID {
			rc.routes = append(rc.routes[:i], rc.routes[i+1:]...)
			return
		}
	}
}

func (rc *routeCache) invalidateIfCurrent(used *regionRoute) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	for i, cached := range rc.routes {
		if cached.regionID != used.regionID {
			continue
		}
		if cached == used {
			rc.routes = append(rc.routes[:i], rc.routes[i+1:]...)
		}
		return
	}
}

type attemptError struct {
	err error
}

func (e *attemptError) Error() string {
	return e.err.Error()
}

func (e *attemptError) Unwrap() error {
	return e.err
}

func retryableFailure(err error) error {
	return &attemptError{err: err}
}

func classifiedFailure(decision compat.ErrorDecision, err error) error {
	if decision.Retry != compat.RetryNone {
		return retryableFailure(err)
	}
	return err
}

func retryable(err error) bool {
	var attempt *attemptError
	return errors.As(err, &attempt)
}

func cause(err error) error {
	var attempt *attemptError
	if errors.As(err, &attempt) {
		return attempt.err
	}
	return err
}

func protocolFailure(format string, args ...any) error {
	return status.Errorf(codes.Unknown, "compat: "+format, args...)
}

func waitBackoff(ctx context.Context, backoff time.Duration) bool {
	timer := time.NewTimer(backoff)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func dialOptions() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableRetry(),
	}
}

func discoveryContext(cfg Config) (context.Context, context.CancelFunc) {
	base := cfg.Context
	if base == nil {
		base = context.Background()
	}
	limit := discoveryTimeout
	if cfg.DialTimeout > 0 && cfg.DialTimeout < limit {
		limit = cfg.DialTimeout
	}
	return context.WithTimeout(base, limit)
}

func bindMembers(resp *native.GetMembersResponse) (uint64, error) {
	header := resp.GetHeader()
	if header == nil {
		return 0, protocolFailure("get members response is missing its header")
	}
	if nativeErr := header.GetError(); nativeErr != nil {
		return 0, compat.MapError(nativeErr)
	}
	if header.GetClusterId() == 0 {
		return 0, protocolFailure("get members response carries cluster id 0")
	}
	return header.GetClusterId(), nil
}

func (c *Client) attempts() int {
	if c.cfg.MaxUnaryRetries == 0 {
		return defaultUnaryAttempts
	}
	return 1 + int(c.cfg.MaxUnaryRetries)
}

func (c *Client) backoff() time.Duration {
	if c.cfg.BackoffWaitBetween > 0 {
		return c.cfg.BackoffWaitBetween
	}
	return defaultBackoff
}

func (c *Client) logRetry(call string, attempt int, err error) {
	c.log.Debug("retrying request", zap.String("call", call), zap.Int("attempt", attempt), zap.Error(err))
}

func (c *Client) mergeContext(ctx context.Context) (context.Context, func()) {
	if ctx == nil {
		ctx = context.Background()
	}
	merged, cancel := context.WithCancel(ctx)
	if c.ctx.Err() != nil {
		cancel()
		return merged, cancel
	}
	stop := context.AfterFunc(c.ctx, cancel)
	return merged, func() {
		stop()
		cancel()
	}
}

func (c *Client) requestHeader() *native.RequestHeader {
	return &native.RequestHeader{ClusterId: c.cluster}
}

func (c *Client) regionContext(route *regionRoute) *native.RegionContext {
	return &native.RegionContext{RegionId: route.regionID, Epoch: route.epoch}
}

func (c *Client) stickyError() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sticky
}

func (c *Client) failSticky(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sticky == nil {
		c.sticky = err
		c.log.Error("cluster id mismatch, the client must be recreated", zap.Uint64("bound_cluster_id", c.cluster), zap.Error(err))
	}
}

func (c *Client) checkCluster(header *native.ResponseHeader) error {
	if header.GetClusterId() != c.cluster {
		return protocolFailure("response cluster %d does not match bound cluster %d", header.GetClusterId(), c.cluster)
	}
	return nil
}

func (c *Client) schedulerClient() (native.SchedulerClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errClientClosed
	}
	return c.sched, nil
}

func (c *Client) storeTarget(storeID uint64) (storeTarget, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	target, ok := c.stores[storeID]
	return target, ok && target.address != ""
}

func (c *Client) nextStoreSeq() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.storeSeq++
	return c.storeSeq
}

func (c *Client) putStoreTarget(storeID uint64, address string, seq uint64) (storeTarget, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return storeTarget{}, errClientClosed
	}
	current, ok := c.stores[storeID]
	if ok && seq <= current.seq {
		c.mu.Unlock()
		if current.address == "" {
			return storeTarget{}, retryableFailure(status.Error(codes.Unavailable, "store address was invalidated during discovery"))
		}
		return current, nil
	}
	target := storeTarget{address: address, seq: seq}
	if current.address == address {
		target.conn = current.conn
	}
	c.stores[storeID] = target
	var retired *grpc.ClientConn
	if current.address != address && current.conn != nil && c.conns[current.address] == current.conn {
		retired = current.conn
		for _, other := range c.stores {
			if other.conn == retired {
				retired = nil
				break
			}
		}
		if retired != nil {
			delete(c.conns, current.address)
		}
	}
	c.mu.Unlock()
	c.closeStoreConn(storeID, current.address, retired)
	return target, nil
}

func (c *Client) invalidateStoreTarget(storeID uint64, used storeTarget) {
	c.mu.Lock()
	if c.closed || c.stores[storeID] != used {
		c.mu.Unlock()
		return
	}
	c.storeSeq++
	c.stores[storeID] = storeTarget{seq: c.storeSeq}
	conn := used.conn
	if conn != nil && c.conns[used.address] == conn {
		delete(c.conns, used.address)
	} else {
		conn = nil
	}
	c.mu.Unlock()
	c.closeStoreConn(storeID, used.address, conn)
}

func (c *Client) closeStoreConn(storeID uint64, address string, conn *grpc.ClientConn) {
	if conn != nil {
		if err := conn.Close(); err != nil {
			c.log.Warn("connection.close_failed", zap.String("phase", "store_refresh"), zap.Uint64("store_id", storeID), zap.String("endpoint", address), zap.Error(err))
		}
	}
}

func (c *Client) storeConn(storeID uint64, target storeTarget) (*grpc.ClientConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errClientClosed
	}
	current := c.stores[storeID]
	if target.address == "" || current.seq != target.seq || current.address != target.address {
		return nil, retryableFailure(status.Error(codes.Unavailable, "store address changed before connection"))
	}
	conn, ok := c.conns[target.address]
	if !ok {
		var err error
		conn, err = grpc.NewClient(target.address, dialOptions()...)
		if err != nil {
			return nil, err
		}
		c.conns[target.address] = conn
	}
	target.conn = conn
	c.stores[storeID] = target
	return conn, nil
}

func (c *Client) discover() error {
	ctx, cancel := discoveryContext(c.cfg)
	defer cancel()
	var lastErr error
	for _, endpoint := range c.endpoints {
		target, err := dialTarget(endpoint)
		if err != nil {
			return err
		}
		conn, err := grpc.NewClient(target, dialOptions()...)
		if err != nil {
			lastErr = err
			continue
		}
		scheduler := native.NewSchedulerClient(conn)
		resp, err := scheduler.GetMembers(ctx, &native.GetMembersRequest{})
		if err != nil {
			if closeErr := conn.Close(); closeErr != nil {
				c.log.Warn("connection.close_failed", zap.String("phase", "discovery"), zap.String("endpoint", endpoint), zap.Error(closeErr))
			}
			lastErr = err
			c.log.Warn("scheduler endpoint is unreachable", zap.String("endpoint", endpoint), zap.Error(err))
			continue
		}
		cluster, err := bindMembers(resp)
		if err != nil {
			if closeErr := conn.Close(); closeErr != nil {
				c.log.Warn("connection.close_failed", zap.String("phase", "discovery"), zap.String("endpoint", endpoint), zap.Error(closeErr))
			}
			lastErr = err
			c.log.Warn("scheduler endpoint returned an unusable membership response", zap.String("endpoint", endpoint), zap.Error(err))
			continue
		}
		c.mu.Lock()
		c.sched = scheduler
		c.conns[target] = conn
		c.cluster = cluster
		c.mu.Unlock()
		c.log.Info("bound cluster via scheduler", zap.String("endpoint", endpoint), zap.Uint64("cluster_id", cluster))
		return nil
	}
	if lastErr == nil {
		lastErr = errors.New("clientv3: no scheduler endpoint is configured")
	}
	return lastErr
}

func routeFromNative(route *native.RegionRoute) *regionRoute {
	region := route.GetRegion()
	if region == nil {
		return nil
	}
	entry := &regionRoute{
		regionID: region.GetRegionId(),
		start:    region.GetRange().GetStartKey(),
		end:      region.GetRange().GetEndKey(),
		epoch:    region.GetEpoch(),
	}
	leader := route.GetLeader()
	if leader.GetPeerId() != 0 && leader.GetStoreId() != 0 {
		entry.leader = true
		entry.storeID = leader.GetStoreId()
	}
	return entry
}

func (c *Client) route(ctx context.Context, params routed) (*regionRoute, error) {
	if cached, ok := c.routes.lookup(params.RouteKey()); ok {
		if params.CoveredBy(cached.start, cached.end) {
			return cached, nil
		}
		c.routes.invalidate(cached.regionID)
	}
	scheduler, err := c.schedulerClient()
	if err != nil {
		return nil, err
	}
	seq := c.routes.nextSeq()
	resp, err := scheduler.GetRegion(ctx, &native.GetRegionRequest{Header: c.requestHeader(), Key: params.RouteKey()})
	if err != nil {
		return nil, retryableFailure(err)
	}
	header := resp.GetHeader()
	if header == nil {
		return nil, protocolFailure("get region response is missing its header")
	}
	if nativeErr := header.GetError(); nativeErr != nil {
		if resp.GetRoute() != nil {
			return nil, protocolFailure("region error response also carries a route")
		}
		mapped := compat.MapError(nativeErr)
		if mapped == rpctypes.ErrClusterIDMismatch {
			c.failSticky(mapped)
		}
		decision, classifyErr := compat.ClassifyError(compat.OperationRead, nativeErr)
		if classifyErr != nil {
			return nil, protocolFailure("malformed region error response: %v", classifyErr)
		}
		return nil, classifiedFailure(decision, mapped)
	}
	if err := c.checkCluster(header); err != nil {
		return nil, err
	}
	route := routeFromNative(resp.GetRoute())
	if route == nil {
		return nil, protocolFailure("get region response is missing its route")
	}
	if !params.CoveredBy(route.start, route.end) {
		return nil, status.Errorf(codes.FailedPrecondition, "compat: region %d does not cover the complete range", route.regionID)
	}
	c.routes.put(route, seq)
	if !route.leader {
		return nil, retryableFailure(status.Error(codes.Unavailable, "compat: region leader is not available"))
	}
	return route, nil
}

func (c *Client) refreshRouteMetadata(route *regionRoute, nativeErr *native.Error) {
	if storeID := compat.LeaderStoreHint(nativeErr); storeID != 0 {
		c.routes.applyLeaderHint(route, storeID)
		return
	}
	c.routes.invalidateIfCurrent(route)
}

func (c *Client) storeClient(ctx context.Context, storeID uint64) (native.KvClient, storeTarget, error) {
	target, ok := c.storeTarget(storeID)
	if !ok {
		seq := c.nextStoreSeq()
		scheduler, err := c.schedulerClient()
		if err != nil {
			return nil, storeTarget{}, err
		}
		resp, err := scheduler.GetStore(ctx, &native.GetStoreRequest{Header: c.requestHeader(), StoreId: storeID})
		if err != nil {
			return nil, storeTarget{}, retryableFailure(err)
		}
		header := resp.GetHeader()
		if header == nil {
			return nil, storeTarget{}, protocolFailure("get store response is missing its header")
		}
		if nativeErr := header.GetError(); nativeErr != nil {
			if resp.GetStore() != nil {
				return nil, storeTarget{}, protocolFailure("store error response also carries a store")
			}
			if missing := nativeErr.GetStoreNotFound(); missing != nil {
				if err := c.checkCluster(header); err != nil {
					return nil, storeTarget{}, err
				}
				if missing.GetStoreId() != storeID {
					return nil, storeTarget{}, protocolFailure("store not found response refers to another store")
				}
				return nil, storeTarget{}, retryableFailure(status.Errorf(codes.Unavailable, "store %d has not registered its current address", storeID))
			}
			mapped := compat.MapError(nativeErr)
			if mapped == rpctypes.ErrClusterIDMismatch {
				c.failSticky(mapped)
			}
			decision, classifyErr := compat.ClassifyError(compat.OperationRead, nativeErr)
			if classifyErr != nil {
				return nil, storeTarget{}, protocolFailure("malformed store error response: %v", classifyErr)
			}
			return nil, storeTarget{}, classifiedFailure(decision, mapped)
		}
		if err := c.checkCluster(header); err != nil {
			return nil, storeTarget{}, err
		}
		if resp.GetStore().GetStoreId() != storeID {
			return nil, storeTarget{}, protocolFailure("get store response carries another store")
		}
		address := resp.GetStore().GetClientAddress()
		if address == "" {
			return nil, storeTarget{}, protocolFailure("get store response is missing the store client address")
		}
		address, err = dialTarget(address)
		if err != nil {
			return nil, storeTarget{}, err
		}
		target, err = c.putStoreTarget(storeID, address, seq)
		if err != nil {
			return nil, storeTarget{}, err
		}
	}
	conn, err := c.storeConn(storeID, target)
	if err != nil {
		return nil, storeTarget{}, err
	}
	target.conn = conn
	return native.NewKvClient(conn), target, nil
}
