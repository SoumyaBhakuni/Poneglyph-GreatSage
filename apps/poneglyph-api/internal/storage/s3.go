package storage

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

type Config struct {
	Endpoint        string
	Region          string
	Bucket          string
	AccessKeyID     string
	SecretAccessKey string
	UsePathStyle    bool
}

type S3Storage struct {
	Client        *s3.Client
	PresignClient *s3.PresignClient
	Bucket        string
}

func NewS3Storage(cfg Config) (*S3Storage, error) {
	if cfg.Endpoint == "" {
		return nil, fmt.Errorf("S3 endpoint is required")
	}

	if cfg.Bucket == "" {
		return nil, fmt.Errorf("S3 bucket is required")
	}

	if cfg.AccessKeyID == "" || cfg.SecretAccessKey == "" {
		return nil, fmt.Errorf("S3 credentials are required")
	}

	awsConfig := aws.Config{
		Region: cfg.Region,
		Credentials: credentials.NewStaticCredentialsProvider(
			cfg.AccessKeyID,
			cfg.SecretAccessKey,
			"",
		),
	}

	client := s3.NewFromConfig(
		awsConfig,
		func(options *s3.Options) {
			options.BaseEndpoint = aws.String(cfg.Endpoint)
			options.UsePathStyle = cfg.UsePathStyle
		},
	)

	return &S3Storage{
		Client:        client,
		PresignClient: s3.NewPresignClient(client),
		Bucket:        cfg.Bucket,
	}, nil
}

func (s *S3Storage) EnsureBucket(ctx context.Context) error {
	_, err := s.Client.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(s.Bucket),
	})
	if err == nil {
		return nil
	}

	_, createErr := s.Client.CreateBucket(ctx, &s3.CreateBucketInput{
		Bucket: aws.String(s.Bucket),
	})
	if createErr != nil {
		if apiErr, ok := createErr.(smithy.APIError); ok {
			code := apiErr.ErrorCode()
			if code == "BucketAlreadyExists" ||
				code == "BucketAlreadyOwnedByYou" {
				return nil
			}
		}

		return fmt.Errorf("create S3 bucket %s: %w", s.Bucket, createErr)
	}

	return nil
}

func (s *S3Storage) PutObject(
	ctx context.Context,
	key string,
	contentType string,
	body io.Reader,
	size int64,
) error {
	_, err := s.Client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(s.Bucket),
		Key:           aws.String(key),
		Body:          body,
		ContentType:   aws.String(contentType),
		ContentLength: aws.Int64(size),
	})
	if err != nil {
		return fmt.Errorf("upload object to S3: %w", err)
	}

	return nil
}

func (s *S3Storage) GetObject(
	ctx context.Context,
	key string,
) (*s3.GetObjectOutput, error) {
	result, err := s.Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.Bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, fmt.Errorf("get object from S3: %w", err)
	}

	return result, nil
}

func (s *S3Storage) PresignGetObject(
	ctx context.Context,
	key string,
	ttl time.Duration,
) (string, time.Time, error) {
	if s.PresignClient == nil {
		s.PresignClient = s3.NewPresignClient(s.Client)
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}

	expiresAt := time.Now().UTC().Add(ttl)
	req, err := s.PresignClient.PresignGetObject(
		ctx,
		&s3.GetObjectInput{
			Bucket: aws.String(s.Bucket),
			Key:    aws.String(key),
		},
		s3.WithPresignExpires(ttl),
	)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("presign S3 object download: %w", err)
	}

	return req.URL, expiresAt, nil
}

func (s *S3Storage) DeleteObject(
	ctx context.Context,
	key string,
) error {
	_, err := s.Client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.Bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return fmt.Errorf("delete object from S3: %w", err)
	}

	return nil
}

func (s *S3Storage) Ping(ctx context.Context) error {
	_, err := s.Client.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(s.Bucket),
	})
	if err != nil {
		return fmt.Errorf("check S3 bucket availability: %w", err)
	}

	return nil
}
