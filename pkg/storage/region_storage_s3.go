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

package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pingcap/log"

	"github.com/tikv/pd/pkg/core"
	"github.com/tikv/pd/pkg/encryption"
	"github.com/tikv/pd/pkg/errs"
	s3storage "github.com/tikv/pd/pkg/storage/s3"
	"github.com/tikv/pd/pkg/utils/logutil"
	"github.com/tikv/pd/pkg/utils/syncutil"
)

const (
	regionS3ObjectDir     = "regions"
	regionS3ObjectSuffix  = ".json"
	regionS3RecordVersion = 1
)

type s3RegionRecord struct {
	Version int            `json:"version"`
	Region  *metapb.Region `json:"region"`
}

type s3RegionOp struct {
	data   []byte
	delete bool
}

type s3RegionStorage struct {
	store        s3storage.ObjectStore
	regionPrefix string
	ekm          *encryption.Manager

	mu        syncutil.RWMutex
	batch     map[string]s3RegionOp
	batchSize int
	flushRate time.Duration
	flushTime time.Time
	ctx       context.Context
	cancel    context.CancelFunc
}

func newS3RegionStorage(
	ctx context.Context,
	store s3storage.ObjectStore,
	prefix string,
	ekm *encryption.Manager,
) *s3RegionStorage {
	p := strings.Trim(prefix, "/")
	regionPrefix := path.Join(p, regionS3ObjectDir)
	if regionPrefix == "" {
		regionPrefix = regionS3ObjectDir
	}
	regionPrefix += "/"

	newCtx, cancel := context.WithCancel(ctx)
	s := &s3RegionStorage{
		store:        store,
		regionPrefix: regionPrefix,
		ekm:          ekm,
		batch:        make(map[string]s3RegionOp, defaultBatchSize),
		batchSize:    defaultBatchSize,
		flushRate:    defaultFlushRate,
		flushTime:    time.Now().Add(defaultFlushRate),
		ctx:          newCtx,
		cancel:       cancel,
	}
	go s.backgroundFlush()
	return s
}

func (s *s3RegionStorage) regionObjectKey(regionID uint64) string {
	return s.regionPrefix + fmt.Sprintf("%020d%s", regionID, regionS3ObjectSuffix)
}

func (s *s3RegionStorage) backgroundFlush() {
	defer logutil.LogPanic()
	ticker := time.NewTicker(defaultDirtyFlushTick)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			s.mu.RLock()
			needFlush := s.flushTime.Before(time.Now())
			s.mu.RUnlock()
			if !needFlush {
				continue
			}
			if err := s.Flush(); err != nil {
				log.Error("flush s3 region storage failed", errs.ZapError(err))
			}
		case <-s.ctx.Done():
			return
		}
	}
}

// LoadRegion implements the `endpoint.RegionStorage` interface.
func (s *s3RegionStorage) LoadRegion(regionID uint64, region *metapb.Region) (bool, error) {
	return s.loadRegionWithContext(s.ctx, regionID, region)
}

func (s *s3RegionStorage) loadRegionWithContext(ctx context.Context, regionID uint64, region *metapb.Region) (bool, error) {
	if region == nil {
		return false, errors.New("region is nil")
	}
	key := s.regionObjectKey(regionID)
	data, _, err := s.store.Get(ctx, key)
	if err != nil {
		if errors.Is(err, s3storage.ErrObjectNotFound) {
			return false, nil
		}
		return false, err
	}
	decoded, err := decodeS3RegionRecord(data)
	if err != nil {
		return true, err
	}
	if err := encryption.DecryptRegion(decoded, s.ekm); err != nil {
		return true, err
	}
	*region = *decoded
	return true, nil
}

// LoadRegions implements the `endpoint.RegionStorage` interface.
func (s *s3RegionStorage) LoadRegions(ctx context.Context, f func(region *core.RegionInfo) []*core.RegionInfo) error {
	keys, err := s.store.List(ctx, s.regionPrefix)
	if err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}
	ids := make([]uint64, 0, len(keys))
	for _, key := range keys {
		id, ok := parseRegionIDFromKey(key)
		if !ok {
			continue
		}
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	for _, id := range ids {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		region := &metapb.Region{}
		ok, err := s.loadRegionWithContext(ctx, id, region)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		overlaps := f(core.NewRegionInfo(region, nil, core.SetSource(core.Storage)))
		for _, item := range overlaps {
			if err := s.DeleteRegion(item.GetMeta()); err != nil {
				return err
			}
		}
	}
	return nil
}

// SaveRegion implements the `endpoint.RegionStorage` interface.
func (s *s3RegionStorage) SaveRegion(region *metapb.Region) error {
	if region == nil {
		return errors.New("region is nil")
	}
	encryptedRegion, err := encryption.EncryptRegion(region, s.ekm)
	if err != nil {
		return err
	}
	data, err := encodeS3RegionRecord(encryptedRegion)
	if err != nil {
		return err
	}
	return s.saveIntoBatch(s.regionObjectKey(region.GetId()), data, false)
}

// DeleteRegion implements the `endpoint.RegionStorage` interface.
func (s *s3RegionStorage) DeleteRegion(region *metapb.Region) error {
	if region == nil {
		return errors.New("region is nil")
	}
	return s.saveIntoBatch(s.regionObjectKey(region.GetId()), nil, true)
}

// Flush implements the `endpoint.RegionStorage` interface.
func (s *s3RegionStorage) Flush() error {
	ops := s.swapBatch()
	if len(ops) == 0 {
		return nil
	}
	if err := s.applyOps(ops); err != nil {
		s.requeueOps(ops)
		return err
	}
	return nil
}

// Close implements the `endpoint.RegionStorage` interface.
func (s *s3RegionStorage) Close() error {
	err := s.Flush()
	s.cancel()
	return err
}

func (s *s3RegionStorage) saveIntoBatch(key string, data []byte, deleteOp bool) error {
	flushNow := false
	s.mu.Lock()
	s.batch[key] = s3RegionOp{data: data, delete: deleteOp}
	if len(s.batch) >= s.batchSize {
		flushNow = true
	} else {
		s.flushTime = time.Now().Add(s.flushRate)
	}
	s.mu.Unlock()
	if flushNow {
		return s.Flush()
	}
	return nil
}

func (s *s3RegionStorage) swapBatch() map[string]s3RegionOp {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.batch) == 0 {
		return nil
	}
	ops := s.batch
	s.batch = make(map[string]s3RegionOp, s.batchSize)
	s.flushTime = time.Now().Add(s.flushRate)
	return ops
}

func (s *s3RegionStorage) applyOps(ops map[string]s3RegionOp) error {
	for key, op := range ops {
		var err error
		if op.delete {
			err = s.store.Delete(s.ctx, key)
			if errors.Is(err, s3storage.ErrObjectNotFound) {
				err = nil
			}
		} else {
			_, err = s.store.Put(s.ctx, key, op.data, nil, false)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *s3RegionStorage) requeueOps(ops map[string]s3RegionOp) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, op := range ops {
		if _, exists := s.batch[key]; !exists {
			s.batch[key] = op
		}
	}
	if len(s.batch) > 0 {
		s.flushTime = time.Now()
	}
}

func encodeS3RegionRecord(region *metapb.Region) ([]byte, error) {
	record := s3RegionRecord{
		Version: regionS3RecordVersion,
		Region:  region,
	}
	data, err := json.Marshal(&record)
	if err != nil {
		return nil, errs.ErrJSONMarshal.Wrap(err).GenWithStackByArgs()
	}
	return data, nil
}

func decodeS3RegionRecord(data []byte) (*metapb.Region, error) {
	var record s3RegionRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, errs.ErrJSONUnmarshal.Wrap(err).GenWithStackByArgs()
	}
	if record.Region == nil {
		var region metapb.Region
		if err := json.Unmarshal(data, &region); err != nil {
			return nil, errs.ErrJSONUnmarshal.Wrap(err).GenWithStackByArgs()
		}
		return &region, nil
	}
	if record.Version == 0 {
		record.Version = regionS3RecordVersion
	}
	if record.Version != regionS3RecordVersion {
		return nil, errors.New("s3 region record version mismatch")
	}
	return record.Region, nil
}

func parseRegionIDFromKey(key string) (uint64, bool) {
	name := path.Base(key)
	if !strings.HasSuffix(name, regionS3ObjectSuffix) {
		return 0, false
	}
	idStr := strings.TrimSuffix(name, regionS3ObjectSuffix)
	id, err := strconv.ParseUint(idStr, 10, 64)
	if err != nil {
		return 0, false
	}
	return id, true
}
