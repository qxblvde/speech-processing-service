package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strings"

	"audio-ingest-service/internal/application"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

type MinIOConfig struct {
	Endpoint  string
	AccessKey string
	SecretKey string
	Bucket    string
	UseSSL    bool
}

type minioClient interface {
	PutObject(ctx context.Context, bucketName, objectName string, reader io.Reader, objectSize int64, opts minio.PutObjectOptions) (minio.UploadInfo, error)
	GetObject(ctx context.Context, bucketName, objectName string, opts minio.GetObjectOptions) (*minio.Object, error)
	RemoveObject(ctx context.Context, bucketName, objectName string, opts minio.RemoveObjectOptions) error
	BucketExists(ctx context.Context, bucketName string) (bool, error)
	MakeBucket(ctx context.Context, bucketName string, opts minio.MakeBucketOptions) error
}
type minioVersionLister interface {
	ListObjects(context.Context, string, minio.ListObjectsOptions) <-chan minio.ObjectInfo
}

type MinIOStorage struct {
	client minioClient
	lister minioVersionLister
	bucket string
}

func NewMinIOStorage(ctx context.Context, cfg MinIOConfig) (*MinIOStorage, error) {
	if strings.TrimSpace(cfg.Endpoint) == "" {
		return nil, errors.New("minio endpoint is empty")
	}
	if strings.TrimSpace(cfg.AccessKey) == "" || strings.TrimSpace(cfg.SecretKey) == "" {
		return nil, errors.New("minio credentials are empty")
	}
	if strings.TrimSpace(cfg.Bucket) == "" {
		return nil, errors.New("minio bucket is empty")
	}

	client, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure: cfg.UseSSL,
	})
	if err != nil {
		return nil, fmt.Errorf("create minio client: %w", err)
	}

	return newMinIOStorageWithClient(ctx, client, cfg.Bucket)
}

func newMinIOStorageWithClient(ctx context.Context, client minioClient, bucket string) (*MinIOStorage, error) {
	if client == nil {
		return nil, errors.New("minio client is nil")
	}
	if strings.TrimSpace(bucket) == "" {
		return nil, errors.New("minio bucket is empty")
	}

	exists, err := client.BucketExists(ctx, bucket)
	if err != nil {
		return nil, fmt.Errorf("check minio bucket: %w", err)
	}
	if !exists {
		if err := client.MakeBucket(ctx, bucket, minio.MakeBucketOptions{}); err != nil {
			return nil, fmt.Errorf("create minio bucket: %w", err)
		}
	}

	lister, _ := client.(minioVersionLister)
	return &MinIOStorage{client: client, lister: lister, bucket: bucket}, nil
}

func (s *MinIOStorage) ListVersions(ctx context.Context, prefix string) ([]application.VersionedObject, error) {
	if s.lister == nil {
		return nil, errors.New("version inventory unavailable")
	}
	var out []application.VersionedObject
	for object := range s.lister.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{Prefix: prefix, Recursive: true, WithVersions: true}) {
		if object.Err != nil {
			return nil, object.Err
		}
		if object.VersionID == "" || object.VersionID == "null" {
			continue
		}
		out = append(out, application.VersionedObject{Key: object.Key, Version: object.VersionID, Modified: object.LastModified})
	}
	return out, nil
}

func (s *MinIOStorage) Put(ctx context.Context, objectKey string, body io.Reader) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(objectKey) == "" {
		return errors.New("object key is empty")
	}

	_, err := s.client.PutObject(ctx, s.bucket, objectKey, body, -1, minio.PutObjectOptions{
		ContentType: "application/octet-stream",
	})
	if err != nil {
		return fmt.Errorf("put object to minio: %w", err)
	}
	return nil
}

func (s *MinIOStorage) PutVersion(ctx context.Context, key string, body io.Reader) (string, error) {
	if key == "" {
		return "", errors.New("source key required")
	}
	info, err := s.client.PutObject(ctx, s.bucket, key, body, -1, minio.PutObjectOptions{ContentType: "application/octet-stream"})
	if err != nil {
		return "", errors.New("versioned upload failed")
	}
	if info.VersionID == "" || info.VersionID == "null" {
		return "", errors.New("bucket versioning required")
	}
	return info.VersionID, nil
}
func (s *MinIOStorage) GetVersion(ctx context.Context, key, version string) (io.ReadCloser, error) {
	if key == "" || version == "" || version == "null" {
		return nil, errors.New("exact source version required")
	}
	opts := minio.GetObjectOptions{}
	opts.VersionID = version
	object, err := s.client.GetObject(ctx, s.bucket, key, opts)
	if err != nil {
		return nil, errors.New("source version unavailable")
	}
	return &minioReader{ReadCloser: object}, nil
}
func (s *MinIOStorage) DeleteVersion(ctx context.Context, key, version string) error {
	if key == "" || version == "" || version == "null" {
		return errors.New("exact source version required")
	}
	return s.client.RemoveObject(ctx, s.bucket, key, minio.RemoveObjectOptions{VersionID: version})
}

func (s *MinIOStorage) Get(ctx context.Context, objectKey string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(objectKey) == "" {
		return nil, errors.New("object key is empty")
	}

	object, err := s.client.GetObject(ctx, s.bucket, objectKey, minio.GetObjectOptions{})
	if err != nil {
		return nil, fmt.Errorf("get object from minio: %w", objectReadError(err))
	}

	return &minioReader{ReadCloser: object}, nil
}

// MinIO GetObject is lazy: normalize errors from Read as well as GetObject.
type minioReader struct{ io.ReadCloser }

func (r *minioReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	return n, objectReadError(err)
}

func objectReadError(err error) error {
	if minio.ToErrorResponse(err).Code == "NoSuchKey" {
		return errors.Join(fs.ErrNotExist, err)
	}
	return err
}

func (s *MinIOStorage) Delete(ctx context.Context, objectKey string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(objectKey) == "" {
		return errors.New("object key is empty")
	}

	if err := s.client.RemoveObject(ctx, s.bucket, objectKey, minio.RemoveObjectOptions{}); err != nil {
		return fmt.Errorf("remove object from minio: %w", err)
	}
	return nil
}
