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

	"github.com/gogo/protobuf/proto"

	"github.com/pingcap/kvproto/pkg/keyspacepb"

	"github.com/tikv/pd/pkg/errs"
	"github.com/tikv/pd/pkg/storage/endpoint"
	"github.com/tikv/pd/pkg/storage/kv"
	s3storage "github.com/tikv/pd/pkg/storage/s3"
	"github.com/tikv/pd/pkg/utils/keypath"
)

const (
	keyspaceS3RecordVersion = 1
	keyspaceS3ObjectName    = "keyspaces.json"
)

// NewKeyspaceStorageWithS3 creates a keyspace storage backed by S3.
func NewKeyspaceStorageWithS3(ctx context.Context, cfg s3storage.Config, clusterID uint64) (endpoint.KeyspaceStorage, error) {
	if cfg.Region == "" {
		return nil, errors.New("s3 region is required when keyspace storage backend is s3")
	}
	if cfg.Bucket == "" {
		return nil, errors.New("s3 bucket is required when keyspace storage backend is s3")
	}
	prefix := strings.Trim(cfg.Prefix, "/")
	if prefix == "" {
		if clusterID == 0 {
			return nil, errors.New("cluster id is not initialized; set keyspace s3 prefix explicitly")
		}
		prefix = fmt.Sprintf("pd/keyspace/cluster-%d", clusterID)
	}
	store, err := s3storage.NewObjectStore(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &s3KeyspaceStorage{
		store: store,
		key:   path.Join(prefix, keyspaceS3ObjectName),
	}, nil
}

type s3KeyspaceStorage struct {
	store s3storage.ObjectStore
	key   string
}

type s3KeyspaceTxn struct {
	record *keyspaceS3Record
	dirty  bool
}

type keyspaceS3Record struct {
	Version   int                                 `json:"version"`
	Keyspaces map[string]*keyspacepb.KeyspaceMeta `json:"keyspaces,omitempty"`
	NameIndex map[string]uint32                   `json:"name_index,omitempty"`
	IDs       []uint32                            `json:"ids,omitempty"`
}

func newKeyspaceS3Record() *keyspaceS3Record {
	return &keyspaceS3Record{
		Version:   keyspaceS3RecordVersion,
		Keyspaces: make(map[string]*keyspacepb.KeyspaceMeta),
		NameIndex: make(map[string]uint32),
	}
}

func normalizeKeyspaceS3Record(record *keyspaceS3Record) error {
	if record.Version == 0 {
		record.Version = keyspaceS3RecordVersion
	}
	if record.Keyspaces == nil {
		record.Keyspaces = make(map[string]*keyspacepb.KeyspaceMeta)
	}
	if record.NameIndex == nil {
		record.NameIndex = make(map[string]uint32)
	}
	if len(record.IDs) == 0 {
		for idStr, meta := range record.Keyspaces {
			id, err := parseKeyspaceID(idStr)
			if err != nil {
				return err
			}
			if meta != nil {
				if meta.Id == 0 {
					meta.Id = id
				} else if meta.Id != id {
					return errors.New("keyspace meta id mismatch in s3 record")
				}
				if meta.Name != "" {
					record.NameIndex[meta.Name] = meta.Id
				}
			}
			record.IDs = append(record.IDs, id)
		}
		sort.Slice(record.IDs, func(i, j int) bool { return record.IDs[i] < record.IDs[j] })
	} else {
		sort.Slice(record.IDs, func(i, j int) bool { return record.IDs[i] < record.IDs[j] })
		record.IDs = dedupIDs(record.IDs)
	}
	if len(record.NameIndex) == 0 {
		for _, meta := range record.Keyspaces {
			if meta != nil && meta.Name != "" {
				record.NameIndex[meta.Name] = meta.Id
			}
		}
	}
	return nil
}

func (s *s3KeyspaceStorage) RunInTxn(ctx context.Context, f func(txn kv.Txn) error) error {
	record, etag, exists, err := s.loadRecord(ctx)
	if err != nil {
		return err
	}
	txn := &s3KeyspaceTxn{record: record}
	if err := f(txn); err != nil {
		return err
	}
	if !txn.dirty {
		return nil
	}
	return s.saveRecord(ctx, record, etag, exists)
}

func (s *s3KeyspaceStorage) SaveKeyspaceMeta(txn kv.Txn, meta *keyspacepb.KeyspaceMeta) error {
	t, ok := txn.(*s3KeyspaceTxn)
	if !ok {
		return errors.New("invalid keyspace s3 txn")
	}
	if meta == nil {
		return errors.New("keyspace meta is nil")
	}
	id := meta.GetId()
	idStr := strconv.FormatUint(uint64(id), endpoint.SpaceIDBase)
	t.record.Keyspaces[idStr] = cloneKeyspaceMeta(meta)
	t.record.IDs = insertID(t.record.IDs, id)
	t.dirty = true
	return nil
}

func (s *s3KeyspaceStorage) LoadKeyspaceMeta(txn kv.Txn, id uint32) (*keyspacepb.KeyspaceMeta, error) {
	t, ok := txn.(*s3KeyspaceTxn)
	if !ok {
		return nil, errors.New("invalid keyspace s3 txn")
	}
	idStr := strconv.FormatUint(uint64(id), endpoint.SpaceIDBase)
	meta := t.record.Keyspaces[idStr]
	if meta == nil {
		return nil, nil
	}
	return cloneKeyspaceMeta(meta), nil
}

func (s *s3KeyspaceStorage) SaveKeyspaceID(txn kv.Txn, id uint32, name string) error {
	t, ok := txn.(*s3KeyspaceTxn)
	if !ok {
		return errors.New("invalid keyspace s3 txn")
	}
	t.record.NameIndex[name] = id
	t.dirty = true
	return nil
}

func (s *s3KeyspaceStorage) LoadKeyspaceID(txn kv.Txn, name string) (bool, uint32, error) {
	t, ok := txn.(*s3KeyspaceTxn)
	if !ok {
		return false, 0, errors.New("invalid keyspace s3 txn")
	}
	id, ok := t.record.NameIndex[name]
	if !ok {
		return false, 0, nil
	}
	return true, id, nil
}

func (s *s3KeyspaceStorage) LoadRangeKeyspace(txn kv.Txn, startID uint32, limit int) ([]*keyspacepb.KeyspaceMeta, error) {
	t, ok := txn.(*s3KeyspaceTxn)
	if !ok {
		return nil, errors.New("invalid keyspace s3 txn")
	}
	if len(t.record.IDs) == 0 {
		return []*keyspacepb.KeyspaceMeta{}, nil
	}
	start := sort.Search(len(t.record.IDs), func(i int) bool { return t.record.IDs[i] >= startID })
	if start == len(t.record.IDs) {
		return []*keyspacepb.KeyspaceMeta{}, nil
	}
	end := len(t.record.IDs)
	if limit > 0 && start+limit < end {
		end = start + limit
	}
	keyspaces := make([]*keyspacepb.KeyspaceMeta, 0, end-start)
	for _, id := range t.record.IDs[start:end] {
		idStr := strconv.FormatUint(uint64(id), endpoint.SpaceIDBase)
		meta := t.record.Keyspaces[idStr]
		if meta == nil {
			continue
		}
		keyspaces = append(keyspaces, cloneKeyspaceMeta(meta))
	}
	return keyspaces, nil
}

func (s *s3KeyspaceStorage) loadRecord(ctx context.Context) (*keyspaceS3Record, string, bool, error) {
	data, etag, err := s.store.Get(ctx, s.key)
	if err != nil {
		if errors.Is(err, s3storage.ErrObjectNotFound) {
			return newKeyspaceS3Record(), "", false, nil
		}
		return nil, "", false, err
	}
	var record keyspaceS3Record
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, "", false, errs.ErrJSONUnmarshal.Wrap(err).GenWithStackByArgs()
	}
	if err := normalizeKeyspaceS3Record(&record); err != nil {
		return nil, "", false, err
	}
	return &record, etag, true, nil
}

func (s *s3KeyspaceStorage) saveRecord(ctx context.Context, record *keyspaceS3Record, etag string, exists bool) error {
	data, err := json.Marshal(record)
	if err != nil {
		return errs.ErrJSONMarshal.Wrap(err).GenWithStackByArgs()
	}
	var match *string
	if exists {
		if etag == "" {
			return errors.New("empty etag for existing keyspace s3 record")
		}
		match = &etag
	}
	_, err = s.store.Put(ctx, s.key, data, match, !exists)
	if err == nil {
		return nil
	}
	if errors.Is(err, s3storage.ErrPreconditionFailed) {
		return errs.ErrEtcdTxnConflict.FastGenByArgs()
	}
	return err
}

func (t *s3KeyspaceTxn) Save(key, value string) error {
	if id, ok := parseKeyspaceMetaKey(key); ok {
		var meta keyspacepb.KeyspaceMeta
		if err := json.Unmarshal([]byte(value), &meta); err != nil {
			return errs.ErrJSONUnmarshal.Wrap(err).GenWithStackByArgs()
		}
		if meta.Id == 0 {
			meta.Id = id
		} else if meta.Id != id {
			return errors.New("keyspace meta id mismatch in s3 txn save")
		}
		idStr := strconv.FormatUint(uint64(id), endpoint.SpaceIDBase)
		t.record.Keyspaces[idStr] = &meta
		t.record.IDs = insertID(t.record.IDs, id)
		t.dirty = true
		return nil
	}
	if name, ok := parseKeyspaceNameKey(key); ok {
		id64, err := strconv.ParseUint(value, endpoint.SpaceIDBase, 32)
		if err != nil {
			return err
		}
		t.record.NameIndex[name] = uint32(id64)
		t.dirty = true
		return nil
	}
	return errors.New("unsupported key for keyspace s3 txn")
}

func (t *s3KeyspaceTxn) Remove(key string) error {
	if id, ok := parseKeyspaceMetaKey(key); ok {
		idStr := strconv.FormatUint(uint64(id), endpoint.SpaceIDBase)
		delete(t.record.Keyspaces, idStr)
		t.record.IDs = removeID(t.record.IDs, id)
		for name, mapped := range t.record.NameIndex {
			if mapped == id {
				delete(t.record.NameIndex, name)
			}
		}
		t.dirty = true
		return nil
	}
	if name, ok := parseKeyspaceNameKey(key); ok {
		delete(t.record.NameIndex, name)
		t.dirty = true
		return nil
	}
	return errors.New("unsupported key for keyspace s3 txn")
}

func (t *s3KeyspaceTxn) Load(key string) (string, error) {
	if id, ok := parseKeyspaceMetaKey(key); ok {
		idStr := strconv.FormatUint(uint64(id), endpoint.SpaceIDBase)
		meta := t.record.Keyspaces[idStr]
		if meta == nil {
			return "", nil
		}
		data, err := json.Marshal(meta)
		if err != nil {
			return "", errs.ErrJSONMarshal.Wrap(err).GenWithStackByArgs()
		}
		return string(data), nil
	}
	if name, ok := parseKeyspaceNameKey(key); ok {
		id, ok := t.record.NameIndex[name]
		if !ok {
			return "", nil
		}
		return strconv.FormatUint(uint64(id), endpoint.SpaceIDBase), nil
	}
	return "", errors.New("unsupported key for keyspace s3 txn")
}

func (t *s3KeyspaceTxn) LoadRange(key, endKey string, limit int) (keys []string, values []string, err error) {
	prefix := keypath.KeyspaceMetaPrefix()
	if !strings.HasPrefix(key, prefix) {
		return nil, nil, errors.New("unsupported key prefix for keyspace s3 txn")
	}
	startID, ok := parseKeyspaceMetaKey(key)
	if !ok {
		return nil, nil, errors.New("invalid keyspace meta start key")
	}
	_ = endKey
	start := sort.Search(len(t.record.IDs), func(i int) bool { return t.record.IDs[i] >= startID })
	if start == len(t.record.IDs) {
		return nil, nil, nil
	}
	end := len(t.record.IDs)
	if limit > 0 && start+limit < end {
		end = start + limit
	}
	keys = make([]string, 0, end-start)
	values = make([]string, 0, end-start)
	for _, id := range t.record.IDs[start:end] {
		idStr := strconv.FormatUint(uint64(id), endpoint.SpaceIDBase)
		meta := t.record.Keyspaces[idStr]
		if meta == nil {
			continue
		}
		data, err := json.Marshal(meta)
		if err != nil {
			return nil, nil, errs.ErrJSONMarshal.Wrap(err).GenWithStackByArgs()
		}
		keys = append(keys, keypath.KeyspaceMetaPath(id))
		values = append(values, string(data))
	}
	return keys, values, nil
}

func parseKeyspaceMetaKey(key string) (uint32, bool) {
	prefix := keypath.KeyspaceMetaPrefix()
	if !strings.HasPrefix(key, prefix) {
		return 0, false
	}
	idStr := strings.TrimPrefix(key, prefix)
	if idStr == "" {
		return 0, false
	}
	id, err := parseKeyspaceID(idStr)
	if err != nil {
		return 0, false
	}
	return id, true
}

func parseKeyspaceNameKey(key string) (string, bool) {
	prefix := keypath.KeyspaceIDPath("")
	if !strings.HasPrefix(key, prefix) {
		return "", false
	}
	return strings.TrimPrefix(key, prefix), true
}

func parseKeyspaceID(idStr string) (uint32, error) {
	id64, err := strconv.ParseUint(idStr, endpoint.SpaceIDBase, 32)
	if err != nil {
		return 0, err
	}
	return uint32(id64), nil
}

func insertID(ids []uint32, id uint32) []uint32 {
	idx := sort.Search(len(ids), func(i int) bool { return ids[i] >= id })
	if idx < len(ids) && ids[idx] == id {
		return ids
	}
	ids = append(ids, 0)
	copy(ids[idx+1:], ids[idx:])
	ids[idx] = id
	return ids
}

func removeID(ids []uint32, id uint32) []uint32 {
	idx := sort.Search(len(ids), func(i int) bool { return ids[i] >= id })
	if idx >= len(ids) || ids[idx] != id {
		return ids
	}
	copy(ids[idx:], ids[idx+1:])
	return ids[:len(ids)-1]
}

func dedupIDs(ids []uint32) []uint32 {
	if len(ids) == 0 {
		return ids
	}
	out := ids[:1]
	for i := 1; i < len(ids); i++ {
		if ids[i] != out[len(out)-1] {
			out = append(out, ids[i])
		}
	}
	return out
}

func cloneKeyspaceMeta(meta *keyspacepb.KeyspaceMeta) *keyspacepb.KeyspaceMeta {
	if meta == nil {
		return nil
	}
	return proto.Clone(meta).(*keyspacepb.KeyspaceMeta)
}
