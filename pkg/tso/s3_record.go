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

import "time"

const s3RecordVersion = 1

type s3TSORecord struct {
	Version   int                `json:"version"`
	GroupID   uint32             `json:"group_id"`
	Primary   *s3PrimaryRecord   `json:"primary,omitempty"`
	Timestamp *s3TimestampRecord `json:"timestamp,omitempty"`
}

type s3PrimaryRecord struct {
	ID                  uint64   `json:"id"`
	Name                string   `json:"name"`
	ListenUrls          []string `json:"listen_urls"`
	LeaseExpireUnixNano int64    `json:"lease_expire_unix_nano"`
	UpdatedUnixNano     int64    `json:"updated_unix_nano"`
}

type s3TimestampRecord struct {
	SavedUnixNano   int64 `json:"saved_unix_nano"`
	UpdatedUnixNano int64 `json:"updated_unix_nano"`
}

func newS3TSORecord(groupID uint32) s3TSORecord {
	return s3TSORecord{
		Version: s3RecordVersion,
		GroupID: groupID,
	}
}

func (p *s3PrimaryRecord) expired(now time.Time) bool {
	if p == nil || p.LeaseExpireUnixNano == 0 {
		return true
	}
	return now.UnixNano() >= p.LeaseExpireUnixNano
}
