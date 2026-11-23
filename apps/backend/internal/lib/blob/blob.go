// Package blob keeps large payloads outside the database.
package blob

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"durable-agent-workflows/apps/backend/internal/config"
)

const (
	callTimeout = 10 * time.Second
	maxObject   = 64 << 20
)

// Store saves immutable objects.
type Store interface {
	Put(ctx context.Context, key string, data []byte) error
	Get(ctx context.Context, key string) ([]byte, error)
}

// Payload is either inline JSON or a reference to an object.
type Payload struct {
	Inline json.RawMessage `json:"inline,omitempty"`
	Ref    string          `json:"ref,omitempty"`
}

// Codec decides where payloads live.
type Codec struct {
	Store       Store
	InlineLimit int
}

// Put stores data and returns where it is. Large data is uploaded before the caller commits the reference.
func (c Codec) Put(ctx context.Context, tenant, runID string, data json.RawMessage) (Payload, error) {
	if len(data) <= c.InlineLimit {
		return Payload{Inline: data}, nil
	}
	sum := sha256.Sum256(data)
	key := fmt.Sprintf("payloads/%s/%s/%s.json", tenant, runID, hex.EncodeToString(sum[:]))
	if err := c.Store.Put(ctx, key, data); err != nil {
		return Payload{}, fmt.Errorf("store payload: %w", err)
	}
	return Payload{Ref: key}, nil
}

// Get returns the payload data.
func (c Codec) Get(ctx context.Context, p Payload) (json.RawMessage, error) {
	if p.Ref == "" {
		return p.Inline, nil
	}
	data, err := c.Store.Get(ctx, p.Ref)
	if err != nil {
		return nil, fmt.Errorf("load payload: %w", err)
	}
	return data, nil
}

// S3 stores objects in any S3-compatible service.
type S3 struct {
	client *s3.Client
	bucket string
}

// NewS3 creates the client. It does not connect.
func NewS3(cfg config.Storage) *S3 {
	client := s3.New(s3.Options{
		Region:       cfg.Region,
		BaseEndpoint: aws.String(cfg.Endpoint),
		UsePathStyle: true,
		Credentials:  credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, ""),
	})
	return &S3{client: client, bucket: cfg.Bucket}
}

// EnsureBucket creates the bucket if it is missing.
func (s *S3) EnsureBucket(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	_, err := s.client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &s.bucket})
	var owned *types.BucketAlreadyOwnedByYou
	var exists *types.BucketAlreadyExists
	if errors.As(err, &owned) || errors.As(err, &exists) {
		return nil
	}
	return err
}

func (s *S3) Put(ctx context.Context, key string, data []byte) error {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: &s.bucket, Key: &key, Body: bytes.NewReader(data)})
	return err
}

func (s *S3) Get(ctx context.Context, key string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &s.bucket, Key: &key})
	if err != nil {
		return nil, err
	}
	defer func() { _ = out.Body.Close() }()
	return io.ReadAll(io.LimitReader(out.Body, maxObject))
}

// Memory is a store for tests.
type Memory struct {
	mu   sync.Mutex
	data map[string][]byte
}

func NewMemory() *Memory { return &Memory{data: map[string][]byte{}} }

func (m *Memory) Put(_ context.Context, key string, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = bytes.Clone(data)
	return nil
}

func (m *Memory) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	data, ok := m.data[key]
	if !ok {
		return nil, fmt.Errorf("object %q not found", key)
	}
	return data, nil
}

// Len returns the number of stored objects.
func (m *Memory) Len() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.data)
}
