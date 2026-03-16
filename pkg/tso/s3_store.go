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
	"encoding/json"
	"fmt"
	"path"
	"strings"

	perrors "github.com/pingcap/errors"

	s3storage "github.com/tikv/pd/pkg/storage/s3"
)

var (
	errS3ObjectNotFound     = s3storage.ErrObjectNotFound
	errS3PreconditionFailed = s3storage.ErrPreconditionFailed
)

type s3RecordStore struct {
	store  s3storage.ObjectStore
	prefix string
}

func newS3RecordStore(ctx context.Context, cfg S3Config, clusterID uint64) (*s3RecordStore, error) {
	if cfg.Region == "" {
		return nil, perrors.New("s3 region is required")
	}
	if cfg.Bucket == "" {
		return nil, perrors.New("s3 bucket is required")
	}
	prefix := strings.Trim(cfg.Prefix, "/")
	if prefix == "" {
		if clusterID == 0 {
			return nil, perrors.New("cluster id is not initialized; set s3 prefix explicitly")
		}
		prefix = fmt.Sprintf("pd/tso/cluster-%d", clusterID)
	}
	store, err := s3storage.NewObjectStore(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &s3RecordStore{
		store:  store,
		prefix: prefix,
	}, nil
}

func (s *s3RecordStore) key(groupID uint32) string {
	return path.Join(s.prefix, fmt.Sprintf("group-%05d.json", groupID))
}

func (s *s3RecordStore) load(ctx context.Context, groupID uint32) (s3TSORecord, string, error) {
	key := s.key(groupID)
	data, etag, err := s.store.Get(ctx, key)
	if err != nil {
		return s3TSORecord{}, "", err
	}
	var record s3TSORecord
	if err := json.Unmarshal(data, &record); err != nil {
		return s3TSORecord{}, "", perrors.Wrap(err, "unmarshal s3 tso record failed")
	}
	if record.Version == 0 {
		record.Version = s3RecordVersion
	}
	if record.GroupID == 0 {
		record.GroupID = groupID
	}
	if record.GroupID != groupID {
		return s3TSORecord{}, "", perrors.Errorf("s3 tso record group id mismatch: %d != %d", record.GroupID, groupID)
	}
	return record, etag, nil
}

func (s *s3RecordStore) save(ctx context.Context, groupID uint32, record s3TSORecord, etag string, ifNoneMatch bool) (string, error) {
	if record.Version == 0 {
		record.Version = s3RecordVersion
	}
	record.GroupID = groupID
	data, err := json.Marshal(&record)
	if err != nil {
		return "", perrors.Wrap(err, "marshal s3 tso record failed")
	}
	var match *string
	if etag != "" {
		match = &etag
	}
	return s.store.Put(ctx, s.key(groupID), data, match, ifNoneMatch)
}

func (s *s3RecordStore) delete(ctx context.Context, groupID uint32) error {
	return s.store.Delete(ctx, s.key(groupID))
}
