// Copyright 2026 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tso

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/pingcap/failpoint"
	"github.com/pingcap/kvproto/pkg/pdpb"
	"github.com/pingcap/kvproto/pkg/tsopb"

	"github.com/tikv/pd/pkg/keyspace/constant"
	tsoserver "github.com/tikv/pd/pkg/mcs/tso/server"
	tsoapi "github.com/tikv/pd/pkg/mcs/tso/server/apis/v1"
	mcs "github.com/tikv/pd/pkg/mcs/utils/constant"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/utils/keypath"
	"github.com/tikv/pd/pkg/utils/tempurl"
	"github.com/tikv/pd/pkg/utils/testutil"
	"github.com/tikv/pd/pkg/utils/typeutil"
	"github.com/tikv/pd/tests"
)

const rustTSOTestBackend = "rust"

type tsoTestKeyspaceGroupManager interface {
	HandleTSORequest(context.Context, uint32, uint32, uint32) (pdpb.Timestamp, uint32, error)
}

type tsoTestAllocator interface {
	GetMember() tsoTestMember
}

type tsoTestMember interface {
	Name() string
	IsServing() bool
	GetServingUrls() []string
	GetElectionPath() string
	GetPrimaryID() uint64
}

type tsoTestServer interface {
	Name() string
	GetAddr() string
	GetConfig() *tsoserver.Config
	IsServing() bool
	IsKeyspaceServingByGroup(uint32, uint32) bool
	GetMember(uint32, uint32) (tsoTestMember, error)
	GetTSOAllocator(uint32) (tsoTestAllocator, error)
	ResetTS(uint64, bool, bool, uint32) error
	ResignPrimary(uint32, uint32) error
	PauseKeyspaceWatch(bool) error
	GetKeyspaceGroupManager() tsoTestKeyspaceGroupManager
}

type tsoTestCluster interface {
	Destroy()
	DestroyServer(string)
	AddServer(string) error
	ResignPrimary(uint32, uint32) error
	GetPrimaryServer(uint32, uint32) tsoTestServer
	WaitForPrimaryServing(*require.Assertions, uint32, uint32) tsoTestServer
	WaitForDefaultPrimaryServing(*require.Assertions) tsoTestServer
	GetServer(string) tsoTestServer
	GetServers() map[string]tsoTestServer
	GetKeyspaceGroupMember() []endpoint.KeyspaceGroupMember
	GetAddrs() []string
}

type tsoTestServerControl interface {
	resetTS(uint64, bool, bool, uint32) error
	resignPrimary(uint32, uint32) error
	pauseKeyspaceWatch(bool, string) error
}

type externalTSOTestServer struct {
	cfg     *tsoserver.Config
	control tsoTestServerControl
}

type externalTSOTestAllocator struct {
	member tsoTestMember
}

type externalTSOTestMember struct {
	server        *externalTSOTestServer
	keyspaceID    uint32
	keyspaceGroup uint32
	localMember   *tsopb.Participant
}

type externalTSOTestKeyspaceGroupManager struct {
	server *externalTSOTestServer
}

type goTSOTestCluster struct {
	cluster *tests.TestTSOCluster
}

type goTSOTestServerControl struct {
	server *tsoserver.Server
}

type rustTSOTestCluster struct {
	ctx              context.Context
	backendEndpoints string
	servers          map[string]tsoTestServer
	cleanupFuncs     map[string]testutil.CleanupFunc
}

type rustTSOTestServerControl struct {
	addr     string
	cancel   context.CancelFunc
	cmd      *exec.Cmd
	logs     *lockedBuffer
	waitOnce sync.Once
	waitCh   chan struct{}
	waitMu   sync.Mutex
	waitErr  error
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

var (
	rustBinaryOnce sync.Once
	rustBinaryPath string
	rustBinaryErr  error
)

func newTSOTestCluster(ctx context.Context, initialServerCount int, backendEndpoints string) (tsoTestCluster, error) {
	if useRustTSOTestBackend() {
		cluster := &rustTSOTestCluster{
			ctx:              ctx,
			backendEndpoints: backendEndpoints,
			servers:          make(map[string]tsoTestServer, initialServerCount),
			cleanupFuncs:     make(map[string]testutil.CleanupFunc, initialServerCount),
		}
		for range initialServerCount {
			if err := cluster.AddServer(tempurl.Alloc()); err != nil {
				cluster.Destroy()
				return nil, err
			}
		}
		return cluster, nil
	}
	cluster, err := tests.NewTestTSOCluster(ctx, initialServerCount, backendEndpoints)
	if err != nil {
		return nil, err
	}
	return &goTSOTestCluster{cluster: cluster}, nil
}

func startSingleTSOTestServer(
	ctx context.Context,
	re *require.Assertions,
	backendEndpoints,
	listenAddrs string,
) (tsoTestServer, func()) {
	cfg := tsoserver.NewConfig()
	cfg.BackendEndpoints = backendEndpoints
	cfg.ListenAddr = listenAddrs
	cfg.Name = cfg.ListenAddr
	cfg, err := tsoserver.GenerateConfig(cfg)
	re.NoError(err)
	if !useRustTSOTestBackend() {
		err = tests.InitLogger(cfg.Log, cfg.Logger, cfg.LogProps, cfg.Security.RedactInfoLog)
		re.NoError(err)
	}
	server, cleanup, err := newTSOTestServer(ctx, cfg)
	re.NoError(err)
	testutil.Eventually(re, func() bool {
		return healthCheck(server.GetConfig().GetAdvertiseListenAddr())
	}, testutil.WithWaitFor(5*time.Second), testutil.WithTickInterval(50*time.Millisecond))
	return server, cleanup
}

func newTSOTestServer(
	ctx context.Context,
	cfg *tsoserver.Config,
) (tsoTestServer, testutil.CleanupFunc, error) {
	if useRustTSOTestBackend() {
		return newRustTSOTestServer(ctx, cfg)
	}
	server, cleanup, err := tests.NewTSOTestServer(ctx, cfg)
	if err != nil {
		return nil, nil, err
	}
	return &externalTSOTestServer{
		cfg:     server.GetConfig(),
		control: &goTSOTestServerControl{server: server},
	}, cleanup, nil
}

func useRustTSOTestBackend() bool {
	return strings.EqualFold(os.Getenv("PD_TSO_TEST_BACKEND"), rustTSOTestBackend)
}

func enableGoTSOFailpoint(re *require.Assertions, name, action string) {
	if useRustTSOTestBackend() {
		return
	}
	re.NoError(failpoint.Enable(name, action))
}

func disableGoTSOFailpoint(re *require.Assertions, name string) {
	if useRustTSOTestBackend() {
		return
	}
	re.NoError(failpoint.Disable(name))
}

func (a *externalTSOTestAllocator) GetMember() tsoTestMember {
	return a.member
}

func (m *externalTSOTestMember) Name() string {
	return m.localMember.GetName()
}

func (m *externalTSOTestMember) IsServing() bool {
	members, err := m.server.getKeyspaceGroupMembers()
	if err != nil {
		return false
	}
	member, ok := members[m.keyspaceGroup]
	return ok && member.IsPrimary
}

func (m *externalTSOTestMember) GetServingUrls() []string {
	resp, err := m.server.findGroupByKeyspaceID(context.Background(), m.keyspaceID, m.keyspaceGroup, 0)
	if err != nil || resp.GetHeader().GetError() != nil || resp.GetKeyspaceGroup() == nil {
		return nil
	}
	for _, member := range resp.GetKeyspaceGroup().GetMembers() {
		if member.GetIsPrimary() {
			return []string{member.GetAddress()}
		}
	}
	return nil
}

func (m *externalTSOTestMember) GetElectionPath() string {
	return keypath.ElectionPath(&keypath.MsParam{
		ServiceName: mcs.TSOServiceName,
		GroupID:     m.keyspaceGroup,
	})
}

func (m *externalTSOTestMember) GetPrimaryID() uint64 {
	members, err := m.server.getKeyspaceGroupMembers()
	if err != nil {
		return 0
	}
	member, ok := members[m.keyspaceGroup]
	if !ok {
		return 0
	}
	return member.PrimaryID
}

func (m *externalTSOTestKeyspaceGroupManager) HandleTSORequest(
	ctx context.Context,
	keyspaceID, keyspaceGroupID uint32,
	count uint32,
) (pdpb.Timestamp, uint32, error) {
	conn, err := dialTSO(ctx, m.server.GetAddr())
	if err != nil {
		return pdpb.Timestamp{}, keyspaceGroupID, err
	}
	defer conn.Close()

	stream, err := tsopb.NewTSOClient(conn).Tso(ctx)
	if err != nil {
		return pdpb.Timestamp{}, keyspaceGroupID, err
	}
	defer stream.CloseSend()

	err = stream.Send(&tsopb.TsoRequest{
		Header: &tsopb.RequestHeader{
			ClusterId:       keypath.ClusterID(),
			KeyspaceId:      keyspaceID,
			KeyspaceGroupId: keyspaceGroupID,
		},
		Count: count,
	})
	if err != nil {
		return pdpb.Timestamp{}, keyspaceGroupID, err
	}
	resp, err := stream.Recv()
	if err != nil {
		return pdpb.Timestamp{}, keyspaceGroupID, err
	}
	if headerErr := resp.GetHeader().GetError(); headerErr != nil {
		return pdpb.Timestamp{}, resp.GetHeader().GetKeyspaceGroupId(), fmt.Errorf("%s", headerErr.GetMessage())
	}
	ts := resp.GetTimestamp()
	return pdpb.Timestamp{
		Physical: ts.GetPhysical(),
		Logical:  ts.GetLogical(),
	}, resp.GetHeader().GetKeyspaceGroupId(), nil
}

func (s *externalTSOTestServer) Name() string {
	return s.cfg.Name
}

func (s *externalTSOTestServer) GetAddr() string {
	return s.cfg.GetListenAddr()
}

func (s *externalTSOTestServer) GetConfig() *tsoserver.Config {
	return s.cfg
}

func (s *externalTSOTestServer) IsServing() bool {
	return s.IsKeyspaceServingByGroup(constant.DefaultKeyspaceID, constant.DefaultKeyspaceGroupID)
}

func (s *externalTSOTestServer) IsKeyspaceServingByGroup(keyspaceID, keyspaceGroupID uint32) bool {
	members, err := s.getKeyspaceGroupMembers()
	if err != nil {
		return false
	}
	member, ok := members[keyspaceGroupID]
	if !ok || !member.IsPrimary {
		return false
	}
	if member.Group.ID != keyspaceGroupID {
		return false
	}
	for _, servedKeyspaceID := range member.Group.Keyspaces {
		if servedKeyspaceID == keyspaceID {
			return true
		}
	}
	return false
}

func (s *externalTSOTestServer) GetMember(keyspaceID, keyspaceGroupID uint32) (tsoTestMember, error) {
	resp, err := s.findGroupByKeyspaceID(context.Background(), keyspaceID, keyspaceGroupID, 0)
	if err != nil {
		return nil, err
	}
	if headerErr := resp.GetHeader().GetError(); headerErr != nil {
		return nil, fmt.Errorf("%s", headerErr.GetMessage())
	}
	if resp.GetKeyspaceGroup() == nil || resp.GetKeyspaceGroup().GetId() != keyspaceGroupID {
		return nil, fmt.Errorf("keyspace group %d is not serving keyspace %d", keyspaceGroupID, keyspaceID)
	}
	members, err := s.getKeyspaceGroupMembers()
	if err != nil {
		return nil, err
	}
	member, ok := members[keyspaceGroupID]
	if !ok {
		return nil, fmt.Errorf("keyspace group %d is not initialized on %s", keyspaceGroupID, s.GetAddr())
	}
	return &externalTSOTestMember{
		server:        s,
		keyspaceID:    keyspaceID,
		keyspaceGroup: keyspaceGroupID,
		localMember:   member.Member,
	}, nil
}

func (s *externalTSOTestServer) GetTSOAllocator(keyspaceGroupID uint32) (tsoTestAllocator, error) {
	members, err := s.getKeyspaceGroupMembers()
	if err != nil {
		return nil, err
	}
	member, ok := members[keyspaceGroupID]
	if !ok {
		return nil, fmt.Errorf("keyspace group %d is not initialized on %s", keyspaceGroupID, s.GetAddr())
	}
	return &externalTSOTestAllocator{
		member: &externalTSOTestMember{
			server:        s,
			keyspaceID:    constant.DefaultKeyspaceID,
			keyspaceGroup: keyspaceGroupID,
			localMember:   member.Member,
		},
	}, nil
}

func (s *externalTSOTestServer) ResetTS(
	ts uint64,
	ignoreSmaller, skipUpperBoundCheck bool,
	keyspaceGroupID uint32,
) error {
	return s.control.resetTS(ts, ignoreSmaller, skipUpperBoundCheck, keyspaceGroupID)
}

func (s *externalTSOTestServer) ResignPrimary(keyspaceID, keyspaceGroupID uint32) error {
	return s.control.resignPrimary(keyspaceID, keyspaceGroupID)
}

func (s *externalTSOTestServer) PauseKeyspaceWatch(paused bool) error {
	return s.control.pauseKeyspaceWatch(paused, s.GetAddr())
}

func (s *externalTSOTestServer) GetKeyspaceGroupManager() tsoTestKeyspaceGroupManager {
	return &externalTSOTestKeyspaceGroupManager{server: s}
}

func (s *externalTSOTestServer) getKeyspaceGroupMembers() (map[uint32]*tsoapi.KeyspaceGroupMember, error) {
	req, err := http.NewRequest(http.MethodGet, s.GetAddr()+tsoapi.APIPathPrefix+"/keyspace-groups/members", http.NoBody)
	if err != nil {
		return nil, err
	}
	resp, err := tests.TestDialClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("get keyspace-group members failed: %s", string(body))
	}
	var members map[uint32]*tsoapi.KeyspaceGroupMember
	if err := json.Unmarshal(body, &members); err != nil {
		return nil, err
	}
	return members, nil
}

func (s *externalTSOTestServer) findGroupByKeyspaceID(
	ctx context.Context,
	keyspaceID, keyspaceGroupID uint32,
	modRevision uint64,
) (*tsopb.FindGroupByKeyspaceIDResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := dialTSO(ctx, s.GetAddr())
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return tsopb.NewTSOClient(conn).FindGroupByKeyspaceID(ctx, &tsopb.FindGroupByKeyspaceIDRequest{
		Header: &tsopb.RequestHeader{
			ClusterId:       keypath.ClusterID(),
			KeyspaceId:      keyspaceID,
			KeyspaceGroupId: keyspaceGroupID,
		},
		KeyspaceId:  keyspaceID,
		ModRevision: modRevision,
	})
}

func (c *goTSOTestServerControl) resetTS(
	ts uint64,
	ignoreSmaller, skipUpperBoundCheck bool,
	keyspaceGroupID uint32,
) error {
	return c.server.ResetTS(ts, ignoreSmaller, skipUpperBoundCheck, keyspaceGroupID)
}

func (c *goTSOTestServerControl) resignPrimary(keyspaceID, keyspaceGroupID uint32) error {
	return c.server.ResignPrimary(keyspaceID, keyspaceGroupID)
}

func (c *goTSOTestServerControl) pauseKeyspaceWatch(paused bool, addr string) error {
	if paused {
		return failpoint.Enable(
			"github.com/tikv/pd/pkg/tso/SkipKeyspaceWatch",
			fmt.Sprintf(`return("%s")`, addr),
		)
	}
	return failpoint.Disable("github.com/tikv/pd/pkg/tso/SkipKeyspaceWatch")
}

func (c *goTSOTestCluster) Destroy() {
	c.cluster.Destroy()
}

func (c *goTSOTestCluster) DestroyServer(addr string) {
	c.cluster.DestroyServer(addr)
}

func (c *goTSOTestCluster) AddServer(addr string) error {
	return c.cluster.AddServer(addr)
}

func (c *goTSOTestCluster) ResignPrimary(keyspaceID, keyspaceGroupID uint32) error {
	return c.cluster.ResignPrimary(keyspaceID, keyspaceGroupID)
}

func (c *goTSOTestCluster) GetPrimaryServer(keyspaceID, keyspaceGroupID uint32) tsoTestServer {
	server := c.cluster.GetPrimaryServer(keyspaceID, keyspaceGroupID)
	if server == nil {
		return nil
	}
	return &externalTSOTestServer{
		cfg:     server.GetConfig(),
		control: &goTSOTestServerControl{server: server},
	}
}

func (c *goTSOTestCluster) WaitForPrimaryServing(
	re *require.Assertions,
	keyspaceID, keyspaceGroupID uint32,
) tsoTestServer {
	server := c.cluster.WaitForPrimaryServing(re, keyspaceID, keyspaceGroupID)
	return &externalTSOTestServer{
		cfg:     server.GetConfig(),
		control: &goTSOTestServerControl{server: server},
	}
}

func (c *goTSOTestCluster) WaitForDefaultPrimaryServing(re *require.Assertions) tsoTestServer {
	server := c.cluster.WaitForDefaultPrimaryServing(re)
	return &externalTSOTestServer{
		cfg:     server.GetConfig(),
		control: &goTSOTestServerControl{server: server},
	}
}

func (c *goTSOTestCluster) GetServer(addr string) tsoTestServer {
	server := c.cluster.GetServer(addr)
	if server == nil {
		return nil
	}
	return &externalTSOTestServer{
		cfg:     server.GetConfig(),
		control: &goTSOTestServerControl{server: server},
	}
}

func (c *goTSOTestCluster) GetServers() map[string]tsoTestServer {
	servers := make(map[string]tsoTestServer, len(c.cluster.GetServers()))
	for addr, server := range c.cluster.GetServers() {
		servers[addr] = &externalTSOTestServer{
			cfg:     server.GetConfig(),
			control: &goTSOTestServerControl{server: server},
		}
	}
	return servers
}

func (c *goTSOTestCluster) GetKeyspaceGroupMember() []endpoint.KeyspaceGroupMember {
	return c.cluster.GetKeyspaceGroupMember()
}

func (c *goTSOTestCluster) GetAddrs() []string {
	return c.cluster.GetAddrs()
}

func (c *rustTSOTestCluster) AddServer(addr string) error {
	cfg := tsoserver.NewConfig()
	cfg.BackendEndpoints = c.backendEndpoints
	cfg.ListenAddr = addr
	cfg.Name = cfg.ListenAddr
	generatedCfg, err := tsoserver.GenerateConfig(cfg)
	if err != nil {
		return err
	}
	server, cleanup, err := newRustTSOTestServer(c.ctx, generatedCfg)
	if err != nil {
		return err
	}
	c.servers[generatedCfg.GetListenAddr()] = server
	c.cleanupFuncs[generatedCfg.GetListenAddr()] = cleanup
	return nil
}

func (c *rustTSOTestCluster) Destroy() {
	for _, cleanup := range c.cleanupFuncs {
		cleanup()
	}
	c.cleanupFuncs = nil
	c.servers = nil
}

func (c *rustTSOTestCluster) DestroyServer(addr string) {
	if cleanup, ok := c.cleanupFuncs[addr]; ok {
		cleanup()
	}
	delete(c.cleanupFuncs, addr)
	delete(c.servers, addr)
}

func (c *rustTSOTestCluster) ResignPrimary(keyspaceID, keyspaceGroupID uint32) error {
	primary := c.GetPrimaryServer(keyspaceID, keyspaceGroupID)
	if primary == nil {
		return fmt.Errorf("no tso server serves this keyspace %d", keyspaceID)
	}
	return primary.ResignPrimary(keyspaceID, keyspaceGroupID)
}

func (c *rustTSOTestCluster) GetPrimaryServer(keyspaceID, keyspaceGroupID uint32) tsoTestServer {
	for _, server := range c.servers {
		if server.IsKeyspaceServingByGroup(keyspaceID, keyspaceGroupID) {
			return server
		}
	}
	return nil
}

func (c *rustTSOTestCluster) WaitForPrimaryServing(
	re *require.Assertions,
	keyspaceID, keyspaceGroupID uint32,
) tsoTestServer {
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		for _, server := range c.servers {
			if server.IsKeyspaceServingByGroup(keyspaceID, keyspaceGroupID) {
				return server
			}
		}
		time.Sleep(100 * time.Millisecond)
	}

	re.FailNowf(
		"WaitForPrimaryServing",
		"keyspace %d group %d did not become serving within 30s\n%s",
		keyspaceID,
		keyspaceGroupID,
		c.describePrimaryServingState(keyspaceID, keyspaceGroupID),
	)
	return nil
}

func (c *rustTSOTestCluster) WaitForDefaultPrimaryServing(re *require.Assertions) tsoTestServer {
	return c.WaitForPrimaryServing(re, constant.DefaultKeyspaceID, constant.DefaultKeyspaceGroupID)
}

func (c *rustTSOTestCluster) GetServer(addr string) tsoTestServer {
	return c.servers[addr]
}

func (c *rustTSOTestCluster) GetServers() map[string]tsoTestServer {
	servers := make(map[string]tsoTestServer, len(c.servers))
	for addr, server := range c.servers {
		servers[addr] = server
	}
	return servers
}

func (c *rustTSOTestCluster) GetKeyspaceGroupMember() []endpoint.KeyspaceGroupMember {
	members := make([]endpoint.KeyspaceGroupMember, 0, len(c.servers))
	for _, server := range c.servers {
		members = append(members, endpoint.KeyspaceGroupMember{
			Address:  server.GetAddr(),
			Priority: mcs.DefaultKeyspaceGroupReplicaPriority,
		})
	}
	return members
}

func (c *rustTSOTestCluster) GetAddrs() []string {
	addrs := make([]string, 0, len(c.servers))
	for _, server := range c.servers {
		addrs = append(addrs, server.GetAddr())
	}
	return addrs
}

func (c *rustTSOTestCluster) describePrimaryServingState(keyspaceID, keyspaceGroupID uint32) string {
	var builder strings.Builder
	for addr, server := range c.servers {
		fmt.Fprintf(&builder, "server=%s\n", addr)
		external, ok := server.(*externalTSOTestServer)
		if !ok {
			builder.WriteString("  state=unavailable\n")
			continue
		}

		members, err := external.getKeyspaceGroupMembers()
		if err != nil {
			fmt.Fprintf(&builder, "  members_error=%v\n", err)
		} else if member, ok := members[keyspaceGroupID]; ok {
			fmt.Fprintf(
				&builder,
				"  members group_id=%d is_primary=%v primary_id=%d keyspaces=%v local_member=%s\n",
				member.Group.ID,
				member.IsPrimary,
				member.PrimaryID,
				member.Group.Keyspaces,
				member.Member.GetName(),
			)
		} else {
			builder.WriteString("  members group=missing\n")
		}

		resp, err := external.findGroupByKeyspaceID(context.Background(), keyspaceID, keyspaceGroupID, 0)
		if err != nil {
			fmt.Fprintf(&builder, "  find_group_error=%v\n", err)
			continue
		}
		if headerErr := resp.GetHeader().GetError(); headerErr != nil {
			fmt.Fprintf(
				&builder,
				"  find_group header_error=%s routed_group=%d\n",
				headerErr.GetMessage(),
				resp.GetHeader().GetKeyspaceGroupId(),
			)
			continue
		}
		if group := resp.GetKeyspaceGroup(); group != nil {
			fmt.Fprintf(
				&builder,
				"  find_group group_id=%d members=%d\n",
				group.GetId(),
				len(group.GetMembers()),
			)
		} else {
			builder.WriteString("  find_group group=nil\n")
		}

		if control, ok := external.control.(*rustTSOTestServerControl); ok {
			if logs := describeRelevantRustLogs(control.logs.String(), keyspaceGroupID); logs != "" {
				builder.WriteString(logs)
			}
		}
	}
	return builder.String()
}

func describeRelevantRustLogs(logs string, keyspaceGroupID uint32) string {
	return describeRelevantRustLogsForGroups(logs, []uint32{keyspaceGroupID})
}

func describeRelevantRustLogsForGroups(logs string, groupIDs []uint32) string {
	const (
		maxMatchedLines = 20
		maxTailLines    = 12
	)

	patterns := make([]string, 0, len(groupIDs)*3)
	for _, groupID := range groupIDs {
		groupPath := fmt.Sprintf("/%05d/", groupID)
		patterns = append(patterns,
			fmt.Sprintf("keyspace group %d", groupID),
			fmt.Sprintf("keyspace-group primary %d", groupID),
			groupPath,
		)
	}

	lines := strings.Split(strings.TrimSpace(logs), "\n")
	if len(lines) == 0 || (len(lines) == 1 && lines[0] == "") {
		return ""
	}

	var builder strings.Builder
	matched := 0
	for _, line := range lines {
		for _, pattern := range patterns {
			if strings.Contains(line, pattern) {
				if matched == 0 {
					builder.WriteString("  rust_logs:\n")
				}
				fmt.Fprintf(&builder, "    %s\n", line)
				matched++
				if matched >= maxMatchedLines {
					return builder.String()
				}
				break
			}
		}
	}
	if matched > 0 {
		return builder.String()
	}

	start := len(lines) - maxTailLines
	if start < 0 {
		start = 0
	}
	builder.WriteString("  rust_logs_tail:\n")
	for _, line := range lines[start:] {
		fmt.Fprintf(&builder, "    %s\n", line)
	}
	return builder.String()
}

func describeMergeTimeoutState(
	cluster tsoTestCluster,
	server *tests.TestServer,
	mergeTarget *endpoint.KeyspaceGroup,
) string {
	var builder strings.Builder
	if mergeTarget == nil {
		builder.WriteString("merge_target=nil\n")
		return builder.String()
	}
	mergeList := []uint32(nil)
	if mergeTarget.MergeState != nil {
		mergeList = mergeTarget.MergeState.MergeList
	}

	fmt.Fprintf(
		&builder,
		"merge_target id=%d is_merge_target=%v keyspaces=%v merge_list=%v\n",
		mergeTarget.ID,
		mergeTarget.IsMergeTarget(),
		mergeTarget.Keyspaces,
		mergeList,
	)

	etcdClient := server.GetEtcdClient()
	if etcdClient == nil {
		builder.WriteString("etcd_client=nil\n")
		return builder.String()
	}

	describeElection := func(groupID uint32) (string, bool) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		electionPath := keypath.ElectionPath(&keypath.MsParam{
			ServiceName: mcs.TSOServiceName,
			GroupID:     groupID,
		})
		resp, err := etcdClient.Get(ctx, electionPath)
		if err != nil {
			return fmt.Sprintf("error=%v", err), false
		}
		if len(resp.Kvs) == 0 {
			return "missing", false
		}
		participant := &tsopb.Participant{}
		if err := participant.Unmarshal(resp.Kvs[0].Value); err != nil {
			return fmt.Sprintf(
				"decode_error=%v lease=%d mod_revision=%d",
				err,
				resp.Kvs[0].Lease,
				resp.Kvs[0].ModRevision,
			), true
		}
		return fmt.Sprintf(
			"name=%s id=%d listen_urls=%v lease=%d mod_revision=%d",
			participant.GetName(),
			participant.GetId(),
			participant.GetListenUrls(),
			resp.Kvs[0].Lease,
			resp.Kvs[0].ModRevision,
		), true
	}

	targetPrimary, targetExists := describeElection(mergeTarget.ID)
	fmt.Fprintf(
		&builder,
		"target_primary exists=%v detail=%s\n",
		targetExists,
		targetPrimary,
	)

	pendingSources := make([]uint32, 0, len(mergeList))
	for _, groupID := range mergeList {
		primaryDetail, exists := describeElection(groupID)
		if !exists {
			continue
		}
		pendingSources = append(pendingSources, groupID)
		fmt.Fprintf(
			&builder,
			"merge_source_primary group_id=%d detail=%s\n",
			groupID,
			primaryDetail,
		)
	}
	if len(pendingSources) == 0 {
		builder.WriteString("merge_source_primaries=none\n")
	}

	rustCluster, ok := cluster.(*rustTSOTestCluster)
	if !ok {
		return builder.String()
	}

	groupIDs := make([]uint32, 0, 1+len(pendingSources))
	groupIDs = append(groupIDs, mergeTarget.ID)
	groupIDs = append(groupIDs, pendingSources...)
	for addr, server := range rustCluster.servers {
		external, ok := server.(*externalTSOTestServer)
		if !ok {
			continue
		}
		control, ok := external.control.(*rustTSOTestServerControl)
		if !ok {
			continue
		}
		if logs := describeRelevantRustLogsForGroups(control.logs.String(), groupIDs); logs != "" {
			fmt.Fprintf(&builder, "server=%s\n%s", addr, logs)
		}
	}
	return builder.String()
}

func newRustTSOTestServer(
	ctx context.Context,
	cfg *tsoserver.Config,
) (tsoTestServer, testutil.CleanupFunc, error) {
	if err := ensureRustTSOTestClusterID(cfg.BackendEndpoints); err != nil {
		return nil, nil, err
	}
	binary, err := ensureRustTSOBinary()
	if err != nil {
		return nil, nil, err
	}

	serverCtx, cancel := context.WithCancel(ctx)
	logs := &lockedBuffer{}
	args := []string{
		"--name", cfg.Name,
		"--backend-endpoints", cfg.BackendEndpoints,
		"--listen-addr", cfg.GetListenAddr(),
		"--advertise-listen-addr", cfg.GetAdvertiseListenAddr(),
		"--lease", strconv.FormatInt(cfg.GetLease(), 10),
		"--tso-save-interval", cfg.GetTSOSaveInterval().String(),
		"--tso-update-physical-interval", cfg.GetTSOUpdatePhysicalInterval().String(),
		"--max-reset-ts-gap", cfg.GetMaxResetTSGap().String(),
		"--enable-test-endpoints",
		"--test-fast-timers",
	}
	cmd := exec.CommandContext(serverCtx, binary, args...)
	cmd.Dir = filepath.Dir(binary)
	cmd.Stdout = logs
	cmd.Stderr = logs
	if err := cmd.Start(); err != nil {
		cancel()
		return nil, nil, err
	}

	control := &rustTSOTestServerControl{
		addr:   cfg.GetAdvertiseListenAddr(),
		cancel: cancel,
		cmd:    cmd,
		logs:   logs,
		waitCh: make(chan struct{}),
	}
	go func() {
		control.setWaitErr(cmd.Wait())
		close(control.waitCh)
	}()

	if err := waitForServerReady(cfg.GetAdvertiseListenAddr(), control); err != nil {
		cancel()
		_ = control.wait(5 * time.Second)
		return nil, nil, err
	}

	cleanup := func() {
		cancel()
		control.wait(5 * time.Second)
	}
	return &externalTSOTestServer{
		cfg:     cfg,
		control: control,
	}, cleanup, nil
}

func ensureRustTSOBinary() (string, error) {
	rustBinaryOnce.Do(func() {
		if custom := os.Getenv("PD_TSO_SERVER_RS_BIN"); custom != "" {
			rustBinaryPath = custom
			return
		}
		root := repoRoot()
		projectDir := filepath.Join(root, "tso-server-rs")
		cmd := exec.Command("cargo", "build", "--offline")
		cmd.Dir = projectDir
		output, err := cmd.CombinedOutput()
		if err != nil {
			rustBinaryErr = fmt.Errorf("build tso-server-rs failed: %w\n%s", err, string(output))
			return
		}
		rustBinaryPath = filepath.Join(projectDir, "target", "debug", "tso-server-rs")
	})
	return rustBinaryPath, rustBinaryErr
}

func ensureRustTSOTestClusterID(backendEndpoints string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := clientv3.New(clientv3.Config{
		Endpoints:   strings.Split(backendEndpoints, ","),
		DialTimeout: 3 * time.Second,
		Context:     ctx,
	})
	if err != nil {
		return err
	}
	defer client.Close()

	resp, err := client.Get(ctx, keypath.ClusterIDPath)
	if err != nil {
		return err
	}
	if len(resp.Kvs) != 0 {
		return nil
	}

	clusterID := keypath.ClusterID()
	if clusterID == 0 {
		return fmt.Errorf("cluster id is not initialized in test process")
	}
	_, err = client.Put(ctx, keypath.ClusterIDPath, string(typeutil.Uint64ToBytes(clusterID)))
	return err
}

func repoRoot() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", "..", ".."))
}

func (c *rustTSOTestServerControl) resetTS(
	ts uint64,
	ignoreSmaller, skipUpperBoundCheck bool,
	keyspaceGroupID uint32,
) error {
	addr := fmt.Sprintf(
		"%s/tso/api/v1/debug/test/keyspace-groups/%d/reset-ts",
		c.addr,
		keyspaceGroupID,
	)
	err := doJSONRequest(
		http.MethodPost,
		addr,
		map[string]any{
			"tso":                    strconv.FormatUint(ts, 10),
			"ignore-smaller":         ignoreSmaller,
			"skip-upper-bound-check": skipUpperBoundCheck,
		},
	)
	if err == nil {
		return nil
	}

	var builder strings.Builder
	fmt.Fprintf(&builder, "%v\n", err)
	fmt.Fprintf(
		&builder,
		"status_probe=%s\n",
		describeHTTPProbe(http.MethodGet, c.addr+"/status", nil),
	)
	fmt.Fprintf(
		&builder,
		"config_probe=%s\n",
		describeHTTPProbe(http.MethodGet, c.addr+"/tso/api/v1/config", nil),
	)
	fmt.Fprintf(
		&builder,
		"reset_get_probe=%s\n",
		describeHTTPProbe(http.MethodGet, addr, nil),
	)
	if logs := describeRelevantRustLogs(c.logs.String(), keyspaceGroupID); logs != "" {
		builder.WriteString(logs)
	}
	return fmt.Errorf("%s", builder.String())
}

func (c *rustTSOTestServerControl) resignPrimary(_, keyspaceGroupID uint32) error {
	return doJSONRequest(
		http.MethodPost,
		fmt.Sprintf(
			"%s/tso/api/v1/debug/test/keyspace-groups/%d/resign-primary",
			c.addr,
			keyspaceGroupID,
		),
		nil,
	)
}

func (c *rustTSOTestServerControl) pauseKeyspaceWatch(paused bool, _ string) error {
	return doJSONRequest(
		http.MethodPut,
		c.addr+"/tso/api/v1/debug/test/watch/keyspace-groups",
		map[string]bool{"paused": paused},
	)
}

func (c *rustTSOTestServerControl) wait(timeout time.Duration) error {
	c.waitOnce.Do(func() {
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		select {
		case <-c.waitCh:
		case <-timer.C:
			if c.cmd.Process != nil {
				_ = c.cmd.Process.Kill()
			}
			timer.Reset(timeout)
			select {
			case <-c.waitCh:
			case <-timer.C:
				c.setWaitErr(fmt.Errorf("timed out waiting for tso-server-rs to exit"))
			}
		}
	})
	return c.getWaitErr()
}

func (c *rustTSOTestServerControl) setWaitErr(err error) {
	c.waitMu.Lock()
	defer c.waitMu.Unlock()
	if c.waitErr == nil {
		c.waitErr = err
	}
}

func (c *rustTSOTestServerControl) getWaitErr() error {
	c.waitMu.Lock()
	defer c.waitMu.Unlock()
	return c.waitErr
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func waitForServerReady(addr string, control *rustTSOTestServerControl) error {
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-control.waitCh:
			err := control.getWaitErr()
			if err == nil {
				return fmt.Errorf("tso-server-rs exited before ready\n%s", control.logs.String())
			}
			return fmt.Errorf("tso-server-rs exited before ready: %w\n%s", err, control.logs.String())
		default:
		}
		if healthCheck(addr) {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("tso-server-rs did not become ready:\n%s", control.logs.String())
}

func healthCheck(addr string) bool {
	resp, err := tests.TestDialClient.Get(addr + "/status")
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func doJSONRequest(method, addr string, payload any) error {
	resp, body, err := doRequest(method, addr, payload)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf(
			"%s %s failed with status %d: %s",
			method,
			addr,
			resp.StatusCode,
			body,
		)
	}
	return nil
}

func doRequest(method, addr string, payload any) (*http.Response, string, error) {
	var body io.Reader
	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			return nil, "", err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequest(method, addr, body)
	if err != nil {
		return nil, "", err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := tests.TestDialClient.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", err
	}
	return resp, string(respBody), nil
}

func describeHTTPProbe(method, addr string, payload any) string {
	resp, body, err := doRequest(method, addr, payload)
	if err != nil {
		return fmt.Sprintf("method=%s addr=%s error=%v", method, addr, err)
	}
	return fmt.Sprintf(
		"method=%s addr=%s status=%d body=%q",
		method,
		addr,
		resp.StatusCode,
		truncateDiagnosticBody(body),
	)
}

func truncateDiagnosticBody(body string) string {
	const maxBodyLength = 256
	if len(body) <= maxBodyLength {
		return body
	}
	return body[:maxBodyLength] + "..."
}

func dialTSO(ctx context.Context, addr string) (*grpc.ClientConn, error) {
	return grpc.DialContext(ctx, grpcTarget(addr), grpc.WithTransportCredentials(insecure.NewCredentials())) //nolint:staticcheck
}

func grpcTarget(addr string) string {
	addr = strings.TrimPrefix(addr, "http://")
	addr = strings.TrimPrefix(addr, "https://")
	return addr
}
