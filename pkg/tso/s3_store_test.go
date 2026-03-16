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
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	s3storage "github.com/tikv/pd/pkg/storage/s3"
)

type fakeAPIError struct {
	code string
}

func (e fakeAPIError) Error() string {
	return "api error"
}

func (e fakeAPIError) ErrorCode() string {
	return e.code
}

func (e fakeAPIError) ErrorMessage() string {
	return e.code
}

func (e fakeAPIError) ErrorFault() smithy.ErrorFault {
	return smithy.FaultUnknown
}

func TestS3RecordStoreLoadSave(t *testing.T) {
	re := require.New(t)
	ctx := context.Background()
	store := &s3RecordStore{
		store:  newFakeS3Store(),
		prefix: "test",
	}

	record := s3TSORecord{
		Timestamp: &s3TimestampRecord{SavedUnixNano: 123},
	}
	etag, err := store.save(ctx, 5, record, "", true)
	re.NoError(err)

	loaded, loadedEtag, err := store.load(ctx, 5)
	re.NoError(err)
	re.Equal(etag, loadedEtag)
	re.Equal(uint32(5), loaded.GroupID)
	re.Equal(s3RecordVersion, loaded.Version)
	re.Equal(int64(123), loaded.Timestamp.SavedUnixNano)

	_, err = store.save(ctx, 5, record, "", true)
	re.ErrorIs(err, errS3PreconditionFailed)

	_, err = store.save(ctx, 5, record, "missing", false)
	re.ErrorIs(err, errS3PreconditionFailed)

	_, err = store.save(ctx, 5, record, etag, false)
	re.NoError(err)

	raw := s3TSORecord{
		Timestamp: &s3TimestampRecord{SavedUnixNano: 456},
	}
	data, err := json.Marshal(&raw)
	re.NoError(err)
	_, err = store.store.Put(ctx, store.key(6), data, nil, true)
	re.NoError(err)

	loaded, _, err = store.load(ctx, 6)
	re.NoError(err)
	re.Equal(uint32(6), loaded.GroupID)
	re.Equal(s3RecordVersion, loaded.Version)
	re.Equal(int64(456), loaded.Timestamp.SavedUnixNano)

	bad := s3TSORecord{
		Version: s3RecordVersion,
		GroupID: 7,
	}
	badData, err := json.Marshal(&bad)
	re.NoError(err)
	_, err = store.store.Put(ctx, store.key(8), badData, nil, true)
	re.NoError(err)
	_, _, err = store.load(ctx, 8)
	re.Error(err)
}

func TestNewS3RecordStoreValidation(t *testing.T) {
	re := require.New(t)
	ctx := context.Background()

	_, err := newS3RecordStore(ctx, S3Config{}, 1)
	re.Error(err)
	_, err = newS3RecordStore(ctx, S3Config{Region: "us-east-1"}, 1)
	re.Error(err)
	_, err = newS3RecordStore(ctx, S3Config{Region: "us-east-1", Bucket: "bucket"}, 0)
	re.Error(err)
}

func TestMapS3Error(t *testing.T) {
	re := require.New(t)

	err := s3storage.MapError(fakeAPIError{code: "NoSuchKey"})
	re.True(errors.Is(err, errS3ObjectNotFound))

	err = s3storage.MapError(fakeAPIError{code: "PreconditionFailed"})
	re.True(errors.Is(err, errS3PreconditionFailed))

	orig := fakeAPIError{code: "Other"}
	err = s3storage.MapError(orig)
	re.Equal(orig, err)
}

func TestS3RecordStoreDelete(t *testing.T) {
	re := require.New(t)
	ctx := context.Background()
	store := &s3RecordStore{
		store:  newFakeS3Store(),
		prefix: "test",
	}

	record := newS3TSORecord(1)
	record.Timestamp = &s3TimestampRecord{SavedUnixNano: 123}
	_, err := store.save(ctx, 1, record, "", true)
	re.NoError(err)

	re.NoError(store.delete(ctx, 1))
	_, _, err = store.load(ctx, 1)
	re.ErrorIs(err, errS3ObjectNotFound)
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type fakeS3HTTPStore struct {
	mu      sync.Mutex
	seq     int
	objects map[string][]byte
}

func newFakeS3HTTPStore() *fakeS3HTTPStore {
	return &fakeS3HTTPStore{
		objects: make(map[string][]byte),
	}
}

func (s *fakeS3HTTPStore) roundTrip(req *http.Request) (*http.Response, error) {
	key := req.URL.Path
	switch req.Method {
	case http.MethodPut:
		body, _ := io.ReadAll(req.Body)
		req.Body.Close()
		s.mu.Lock()
		s.seq++
		s.objects[key] = body
		etag := "etag-" + fmt.Sprint(s.seq)
		s.mu.Unlock()
		header := make(http.Header)
		header.Set("ETag", etag)
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(bytes.NewReader(nil)),
			Header:     header,
			Request:    req,
		}, nil
	case http.MethodGet:
		s.mu.Lock()
		body, ok := s.objects[key]
		s.mu.Unlock()
		if !ok {
			return &http.Response{
				StatusCode: http.StatusNotFound,
				Body:       io.NopCloser(bytes.NewReader(nil)),
				Header:     make(http.Header),
				Request:    req,
			}, nil
		}
		header := make(http.Header)
		header.Set("ETag", "etag")
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(bytes.NewReader(body)),
			Header:     header,
			Request:    req,
		}, nil
	case http.MethodDelete:
		s.mu.Lock()
		delete(s.objects, key)
		s.mu.Unlock()
		return &http.Response{
			StatusCode: http.StatusNoContent,
			Body:       io.NopCloser(bytes.NewReader(nil)),
			Header:     make(http.Header),
			Request:    req,
		}, nil
	default:
		return &http.Response{
			StatusCode: http.StatusBadRequest,
			Body:       io.NopCloser(bytes.NewReader(nil)),
			Header:     make(http.Header),
			Request:    req,
		}, nil
	}
}

func TestAwsS3StoreGetPutDelete(t *testing.T) {
	re := require.New(t)
	ctx := context.Background()
	backend := newFakeS3HTTPStore()
	client := awss3.NewFromConfig(aws.Config{
		Region:      "us-east-1",
		HTTPClient:  &http.Client{Transport: roundTripperFunc(backend.roundTrip)},
		Credentials: aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider("ak", "sk", "")),
	}, func(o *awss3.Options) {
		o.UsePathStyle = true
	})

	store := s3storage.NewObjectStoreWithClient(client, "bucket")
	putEtag, err := store.Put(ctx, "key", []byte("value"), nil, false)
	re.NoError(err)
	re.NotEmpty(putEtag)

	data, getEtag, err := store.Get(ctx, "key")
	re.NoError(err)
	re.Equal("value", string(data))
	re.NotEmpty(getEtag)

	re.NoError(store.Delete(ctx, "key"))
}

func TestNewS3Client(t *testing.T) {
	re := require.New(t)
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_ACCESS_KEY_ID", "ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "sk")

	client, err := s3storage.NewClient(context.Background(), s3storage.Config{
		Region:         "us-east-1",
		ForcePathStyle: true,
	})
	re.NoError(err)
	re.NotNil(client)
}

func TestNewS3ClientWithStaticCredentials(t *testing.T) {
	re := require.New(t)
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")

	client, err := s3storage.NewClient(context.Background(), s3storage.Config{
		Region:          "us-east-1",
		AccessKey:       "ak",
		SecretAccessKey: "sk",
	})
	re.NoError(err)
	re.NotNil(client)
}

func TestNewS3ClientStaticCredentialsValidation(t *testing.T) {
	re := require.New(t)
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	_, err := s3storage.NewClient(context.Background(), s3storage.Config{
		Region:    "us-east-1",
		AccessKey: "ak",
	})
	re.Error(err)
}
