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
	"time"

	perrors "github.com/pingcap/errors"

	"github.com/tikv/pd/pkg/election"
	"github.com/tikv/pd/pkg/utils/typeutil"
)

type s3TSOStorage struct {
	store  *s3RecordStore
	member *s3Participant
}

func newS3TSOStorage(store *s3RecordStore, member *s3Participant) *s3TSOStorage {
	return &s3TSOStorage{
		store:  store,
		member: member,
	}
}

func (s *s3TSOStorage) LoadTimestamp(groupID uint32) (time.Time, error) {
	record, _, err := s.store.load(context.Background(), groupID)
	if err != nil {
		if errors.Is(err, errS3ObjectNotFound) {
			return typeutil.ZeroTime, nil
		}
		return typeutil.ZeroTime, err
	}
	if record.Timestamp == nil || record.Timestamp.SavedUnixNano == 0 {
		return typeutil.ZeroTime, nil
	}
	return time.Unix(0, record.Timestamp.SavedUnixNano), nil
}

func (s *s3TSOStorage) SaveTimestamp(ctx context.Context, groupID uint32, ts time.Time, _ *election.Leadership) error {
	if s.member == nil {
		return perrors.New("s3 tso storage requires a leader member")
	}
	return s.member.saveTimestamp(ctx, ts)
}

func (s *s3TSOStorage) DeleteTimestamp(ctx context.Context, groupID uint32) error {
	return s.store.delete(ctx, groupID)
}
