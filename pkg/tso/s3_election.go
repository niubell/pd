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
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	perrors "github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/tsopb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/member"
)

type s3Participant struct {
	*member.Participant
	store   *s3RecordStore
	groupID uint32

	lease time.Duration

	mu    sync.Mutex
	state s3RecordState

	serving       atomic.Bool
	leaseExpireNs atomic.Int64
	primaryID     atomic.Uint64
	primary       atomic.Value // stores *tsopb.Participant
	campaignCheck atomic.Value // stores func(*election.Leadership) bool
}

type s3RecordState struct {
	record s3TSORecord
	etag   string
}

type s3Primary struct {
	store         *s3RecordStore
	groupID       uint32
	primaryID     uint64
	leaseExpireNs int64
}

func newS3Participant(
	base *member.Participant,
	store *s3RecordStore,
	groupID uint32,
	leaseSeconds int64,
) *s3Participant {
	p := &s3Participant{
		Participant: base,
		store:       store,
		groupID:     groupID,
	}
	if leaseSeconds > 0 {
		p.lease = time.Duration(leaseSeconds) * time.Second
	}
	return p
}

func (p *s3Participant) GetLeadership() *election.Leadership {
	return nil
}

func (p *s3Participant) SetCampaignChecker(checker func(*election.Leadership) bool) {
	p.campaignCheck.Store(checker)
}

func (p *s3Participant) campaignCheckerOK() bool {
	checker := p.campaignCheck.Load()
	if checker == nil {
		return true
	}
	checkerFunc, ok := checker.(func(*election.Leadership) bool)
	if !ok || checkerFunc == nil {
		return true
	}
	return checkerFunc(nil)
}

func (p *s3Participant) IsServing() bool {
	if !p.serving.Load() {
		return false
	}
	expireNs := p.leaseExpireNs.Load()
	if expireNs == 0 || time.Now().UnixNano() >= expireNs {
		p.serving.Store(false)
		return false
	}
	return true
}

func (p *s3Participant) PromoteSelf() {
	p.setPrimary(p.selfParticipant())
}

func (p *s3Participant) GetServingUrls() []string {
	if p.IsServing() {
		return p.selfParticipant().GetListenUrls()
	}
	primary := p.getPrimary()
	if primary == nil {
		return nil
	}
	return primary.GetListenUrls()
}

func (p *s3Participant) Campaign(ctx context.Context, leaseTimeout int64) error {
	if !p.campaignCheckerOK() {
		return errs.ErrCheckCampaign
	}
	if leaseTimeout > 0 {
		p.lease = time.Duration(leaseTimeout) * time.Second
	}
	if p.lease == 0 {
		return perrors.New("s3 election lease is not set")
	}

	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	record, etag, err := p.store.load(ctx, p.groupID)
	if err != nil {
		if !errors.Is(err, errS3ObjectNotFound) {
			return errs.ErrEtcdTxnInternal.Wrap(err).GenWithStackByCause()
		}
		record = newS3TSORecord(p.groupID)
		etag = ""
	}
	if record.Primary != nil && record.Primary.ID != 0 && !record.Primary.expired(now) {
		return errs.ErrEtcdTxnConflict.FastGenByArgs()
	}
	if record.Timestamp == nil {
		record.Timestamp = &s3TimestampRecord{}
	}
	record.Primary = &s3PrimaryRecord{
		ID:                  p.ID(),
		Name:                p.Name(),
		ListenUrls:          p.selfParticipant().GetListenUrls(),
		LeaseExpireUnixNano: now.Add(p.lease).UnixNano(),
		UpdatedUnixNano:     now.UnixNano(),
	}
	newEtag, err := p.store.save(ctx, p.groupID, record, etag, etag == "")
	if err != nil {
		if errors.Is(err, errS3PreconditionFailed) {
			return errs.ErrEtcdTxnConflict.FastGenByArgs()
		}
		return errs.ErrEtcdTxnInternal.Wrap(err).GenWithStackByCause()
	}
	p.updateStateLocked(record, newEtag)
	p.serving.Store(true)
	p.leaseExpireNs.Store(record.Primary.LeaseExpireUnixNano)
	p.setPrimary(p.selfParticipant())
	return nil
}

func (p *s3Participant) Resign() {
	p.serving.Store(false)
	p.leaseExpireNs.Store(0)
	p.setPrimary(nil)

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state.etag == "" {
		return
	}
	record := p.state.record
	record.Primary = nil
	now := time.Now().UnixNano()
	if record.Timestamp == nil {
		record.Timestamp = &s3TimestampRecord{}
	}
	record.Timestamp.UpdatedUnixNano = now
	newEtag, err := p.store.save(context.Background(), p.groupID, record, p.state.etag, false)
	if err != nil {
		log.Warn("failed to clear s3 primary record", zap.Error(err),
			zap.Uint32("keyspace-group-id", p.groupID))
		return
	}
	p.updateStateLocked(record, newEtag)
}

func (p *s3Participant) CheckPrimary() (primaryWatcher, bool) {
	record, _, err := p.store.load(context.Background(), p.groupID)
	if err != nil {
		if errors.Is(err, errS3ObjectNotFound) {
			p.setPrimary(nil)
			return nil, false
		}
		log.Error("failed to load s3 primary record", zap.Error(err),
			zap.Uint32("keyspace-group-id", p.groupID))
		time.Sleep(200 * time.Millisecond)
		return nil, true
	}
	if record.Primary == nil || record.Primary.ID == 0 || record.Primary.expired(time.Now()) {
		p.setPrimary(nil)
		return nil, false
	}
	if record.Primary.ID == p.ID() {
		// Stale primary record from previous run, trigger re-campaign.
		p.setPrimary(nil)
		return nil, false
	}
	primary := &tsopb.Participant{
		Name:       record.Primary.Name,
		Id:         record.Primary.ID,
		ListenUrls: record.Primary.ListenUrls,
	}
	p.setPrimary(primary)
	return &s3Primary{
		store:         p.store,
		groupID:       p.groupID,
		primaryID:     record.Primary.ID,
		leaseExpireNs: record.Primary.LeaseExpireUnixNano,
	}, false
}

func (p *s3Participant) IsPrimaryElected() bool {
	record, _, err := p.store.load(context.Background(), p.groupID)
	if err != nil {
		return false
	}
	if record.Primary == nil || record.Primary.ID == 0 {
		return false
	}
	return !record.Primary.expired(time.Now())
}

func (p *s3Participant) GetPrimaryID() uint64 {
	return p.primaryID.Load()
}

func (p *s3Participant) KeepAlive(ctx context.Context) {
	if p.lease == 0 {
		return
	}
	interval := p.lease / 3
	if interval < 200*time.Millisecond {
		interval = 200 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := p.refreshLease(ctx); err != nil {
				log.Warn("failed to keep s3 primary alive", zap.Error(err),
					zap.Uint32("keyspace-group-id", p.groupID))
				return
			}
		}
	}
}

func (p *s3Participant) refreshLease(ctx context.Context) error {
	if !p.IsServing() {
		return perrors.Errorf("%s due to not serving", errs.NotLeaderErr)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state.etag == "" {
		return perrors.Errorf("%s due to missing leader state", errs.NotLeaderErr)
	}
	record := p.state.record
	if record.Primary == nil || record.Primary.ID != p.ID() {
		return perrors.Errorf("%s due to leader mismatch", errs.NotLeaderErr)
	}
	now := time.Now()
	record.Primary.LeaseExpireUnixNano = now.Add(p.lease).UnixNano()
	record.Primary.UpdatedUnixNano = now.UnixNano()
	newEtag, err := p.store.save(ctx, p.groupID, record, p.state.etag, false)
	if err != nil {
		if errors.Is(err, errS3PreconditionFailed) {
			p.serving.Store(false)
			return perrors.Errorf("%s due to leader changed", errs.NotLeaderErr)
		}
		return err
	}
	p.updateStateLocked(record, newEtag)
	p.leaseExpireNs.Store(record.Primary.LeaseExpireUnixNano)
	return nil
}

func (p *s3Participant) saveTimestamp(ctx context.Context, ts time.Time) error {
	if !p.IsServing() {
		return perrors.Errorf("%s due to not serving", errs.NotLeaderErr)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state.etag == "" {
		return perrors.Errorf("%s due to missing leader state", errs.NotLeaderErr)
	}
	record := p.state.record
	if record.Primary == nil || record.Primary.ID != p.ID() {
		return perrors.Errorf("%s due to leader mismatch", errs.NotLeaderErr)
	}
	if record.Timestamp == nil {
		record.Timestamp = &s3TimestampRecord{}
	}
	if record.Timestamp.SavedUnixNano != 0 && ts.UnixNano() <= record.Timestamp.SavedUnixNano {
		return perrors.Errorf("saving timestamp %d is less than or equal to the previous one %d", ts.UnixNano(), record.Timestamp.SavedUnixNano)
	}
	now := time.Now()
	record.Timestamp.SavedUnixNano = ts.UnixNano()
	record.Timestamp.UpdatedUnixNano = now.UnixNano()
	// Refresh lease together to reduce the chance of expiration.
	record.Primary.LeaseExpireUnixNano = now.Add(p.lease).UnixNano()
	record.Primary.UpdatedUnixNano = now.UnixNano()
	newEtag, err := p.store.save(ctx, p.groupID, record, p.state.etag, false)
	if err != nil {
		if errors.Is(err, errS3PreconditionFailed) {
			p.serving.Store(false)
			return perrors.Errorf("%s due to leader changed", errs.NotLeaderErr)
		}
		return err
	}
	p.updateStateLocked(record, newEtag)
	p.leaseExpireNs.Store(record.Primary.LeaseExpireUnixNano)
	return nil
}

func (p *s3Participant) updateStateLocked(record s3TSORecord, etag string) {
	p.state = s3RecordState{
		record: record,
		etag:   etag,
	}
}

func (p *s3Participant) setPrimary(primary *tsopb.Participant) {
	if primary == nil {
		p.primary.Store((*tsopb.Participant)(nil))
		p.primaryID.Store(0)
		return
	}
	p.primary.Store(primary)
	p.primaryID.Store(primary.Id)
}

func (p *s3Participant) getPrimary() *tsopb.Participant {
	val := p.primary.Load()
	if val == nil {
		return nil
	}
	primary, _ := val.(*tsopb.Participant)
	return primary
}

func (p *s3Participant) selfParticipant() *tsopb.Participant {
	participant, _ := p.GetMember().(*tsopb.Participant)
	if participant == nil {
		return &tsopb.Participant{}
	}
	return participant
}

func (p *s3Primary) Watch(ctx context.Context) {
	interval := time.Second
	if p.leaseExpireNs > 0 {
		remain := time.Until(time.Unix(0, p.leaseExpireNs))
		if remain > 0 {
			interval = remain / 3
		}
	}
	if interval < 200*time.Millisecond {
		interval = 200 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			record, _, err := p.store.load(ctx, p.groupID)
			if err != nil {
				return
			}
			if record.Primary == nil || record.Primary.ID != p.primaryID || record.Primary.expired(time.Now()) {
				return
			}
		}
	}
}

func (p *s3Primary) String() string {
	return fmt.Sprintf("s3-primary{id=%d, group=%d}", p.primaryID, p.groupID)
}
