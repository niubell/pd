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

package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"

	perrors "github.com/pingcap/errors"
)

var (
	// ErrObjectNotFound indicates the target object does not exist.
	ErrObjectNotFound = errors.New("s3 object not found")
	// ErrPreconditionFailed indicates the conditional write failed.
	ErrPreconditionFailed = errors.New("s3 precondition failed")
)

// Config defines the configuration for the S3 backend.
// Credentials are resolved via the standard AWS SDK default chain unless overridden.
type Config struct {
	Region          string `toml:"region" json:"region"`
	Bucket          string `toml:"bucket" json:"bucket"`
	Prefix          string `toml:"prefix" json:"prefix"`
	Endpoint        string `toml:"endpoint" json:"endpoint"`
	ForcePathStyle  bool   `toml:"force-path-style" json:"force-path-style"`
	RoleARN         string `toml:"role-arn" json:"role-arn"`
	AccessKey       string `toml:"access-key" json:"access-key"`
	SecretAccessKey string `toml:"secret-access-key" json:"secret-access-key"`
	SessionToken    string `toml:"session-token" json:"session-token"`
}

// ObjectStore wraps basic S3 object operations with ETag-based conditional writes.
type ObjectStore interface {
	Get(ctx context.Context, key string) ([]byte, string, error)
	Put(ctx context.Context, key string, data []byte, ifMatch *string, ifNoneMatch bool) (string, error)
	Delete(ctx context.Context, key string) error
	// List returns all object keys with the given prefix.
	List(ctx context.Context, prefix string) ([]string, error)
}

// NewClient creates a new AWS S3 client from the given configuration.
func NewClient(ctx context.Context, cfg Config) (*awss3.Client, error) {
	if cfg.AccessKey == "" || cfg.SecretAccessKey == "" {
		if cfg.AccessKey != "" || cfg.SecretAccessKey != "" || cfg.SessionToken != "" {
			return nil, perrors.New("s3 access-key and secret-access-key must both be set when using static credentials")
		}
	}
	opts := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(cfg.Region),
	}
	if cfg.AccessKey != "" && cfg.SecretAccessKey != "" {
		staticCreds := credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretAccessKey, cfg.SessionToken)
		opts = append(opts, awsconfig.WithCredentialsProvider(staticCreds))
	}
	if cfg.Endpoint != "" {
		resolver := aws.EndpointResolverWithOptionsFunc(func(service, region string, _ ...any) (aws.Endpoint, error) {
			if service == awss3.ServiceID {
				return aws.Endpoint{
					URL:               cfg.Endpoint,
					SigningRegion:     cfg.Region,
					HostnameImmutable: true,
				}, nil
			}
			return aws.Endpoint{}, &aws.EndpointNotFoundError{}
		})
		opts = append(opts, awsconfig.WithEndpointResolverWithOptions(resolver))
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, perrors.Wrap(err, "load aws config failed")
	}
	if cfg.RoleARN != "" {
		stsClient := sts.NewFromConfig(awsCfg)
		roleProvider := stscreds.NewAssumeRoleProvider(stsClient, cfg.RoleARN)
		awsCfg.Credentials = aws.NewCredentialsCache(roleProvider)
	}
	return awss3.NewFromConfig(awsCfg, func(o *awss3.Options) {
		o.UsePathStyle = cfg.ForcePathStyle
	}), nil
}

// NewObjectStore creates a new S3 object store using the given configuration.
func NewObjectStore(ctx context.Context, cfg Config) (ObjectStore, error) {
	client, err := NewClient(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return NewObjectStoreWithClient(client, cfg.Bucket), nil
}

// NewObjectStoreWithClient creates a new S3 object store with a pre-built client.
func NewObjectStoreWithClient(client *awss3.Client, bucket string) ObjectStore {
	return &awsStore{
		client: client,
		bucket: bucket,
	}
}

type awsStore struct {
	client *awss3.Client
	bucket string
}

func (s *awsStore) Get(ctx context.Context, key string) ([]byte, string, error) {
	resp, err := s.client.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, "", mapS3Error(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", perrors.Wrap(err, "read s3 object body failed")
	}
	return data, aws.ToString(resp.ETag), nil
}

func (s *awsStore) Put(ctx context.Context, key string, data []byte, ifMatch *string, ifNoneMatch bool) (string, error) {
	input := &awss3.PutObjectInput{
		Bucket:      aws.String(s.bucket),
		Key:         aws.String(key),
		Body:        bytes.NewReader(data),
		ContentType: aws.String("application/json"),
	}
	if ifMatch != nil {
		input.IfMatch = ifMatch
	}
	if ifNoneMatch {
		input.IfNoneMatch = aws.String("*")
	}
	resp, err := s.client.PutObject(ctx, input)
	if err != nil {
		return "", mapS3Error(err)
	}
	return aws.ToString(resp.ETag), nil
}

func (s *awsStore) Delete(ctx context.Context, key string) error {
	_, err := s.client.DeleteObject(ctx, &awss3.DeleteObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return mapS3Error(err)
	}
	return nil
}

func (s *awsStore) List(ctx context.Context, prefix string) ([]string, error) {
	input := &awss3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket),
		Prefix: aws.String(prefix),
	}
	pager := awss3.NewListObjectsV2Paginator(s.client, input)
	keys := make([]string, 0)
	for pager.HasMorePages() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return nil, mapS3Error(err)
		}
		for _, obj := range page.Contents {
			if obj.Key != nil {
				keys = append(keys, aws.ToString(obj.Key))
			}
		}
	}
	return keys, nil
}

func mapS3Error(err error) error {
	if err == nil {
		return nil
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "NoSuchKey", "NotFound":
			return fmt.Errorf("%w: %v", ErrObjectNotFound, err)
		case "PreconditionFailed", "ConditionalRequestFailed":
			return fmt.Errorf("%w: %v", ErrPreconditionFailed, err)
		default:
		}
	}
	return err
}

// MapError converts common S3 errors into stable sentinel errors.
func MapError(err error) error {
	return mapS3Error(err)
}
