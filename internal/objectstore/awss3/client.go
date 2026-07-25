package awss3

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"strings"

	sdkaws "github.com/aws/aws-sdk-go-v2/aws"
	sdkconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// APIClient is the subset of the AWS S3 client used by the backend. Keeping the
// interface local makes request translation testable without network calls.
type APIClient interface {
	HeadObject(context.Context, *s3.HeadObjectInput, ...func(*s3.Options)) (*s3.HeadObjectOutput, error)
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	CreateMultipartUpload(context.Context, *s3.CreateMultipartUploadInput, ...func(*s3.Options)) (*s3.CreateMultipartUploadOutput, error)
	UploadPart(context.Context, *s3.UploadPartInput, ...func(*s3.Options)) (*s3.UploadPartOutput, error)
	ListParts(context.Context, *s3.ListPartsInput, ...func(*s3.Options)) (*s3.ListPartsOutput, error)
	CompleteMultipartUpload(context.Context, *s3.CompleteMultipartUploadInput, ...func(*s3.Options)) (*s3.CompleteMultipartUploadOutput, error)
	AbortMultipartUpload(context.Context, *s3.AbortMultipartUploadInput, ...func(*s3.Options)) (*s3.AbortMultipartUploadOutput, error)
}

var _ APIClient = (*s3.Client)(nil)

// ClientOptions controls AWS configuration without storing credentials.
// Credentials continue to come from the AWS SDK default credential chain.
type ClientOptions struct {
	Region       string
	Profile      string
	BaseEndpoint string
	UsePathStyle bool
}

func (o ClientOptions) Validate() error {
	if strings.TrimSpace(o.Region) != o.Region {
		return errors.New("AWS region cannot contain surrounding whitespace")
	}
	if strings.TrimSpace(o.Profile) != o.Profile {
		return errors.New("AWS profile cannot contain surrounding whitespace")
	}
	if strings.TrimSpace(o.BaseEndpoint) != o.BaseEndpoint {
		return errors.New("S3 base endpoint cannot contain surrounding whitespace")
	}
	if o.BaseEndpoint == "" {
		return nil
	}

	parsed, err := url.ParseRequestURI(o.BaseEndpoint)
	if err != nil {
		return fmt.Errorf("parse S3 base endpoint: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return errors.New("S3 base endpoint must use http or https")
	}
	if parsed.Host == "" {
		return errors.New("S3 base endpoint must include a host")
	}
	if parsed.User != nil {
		return errors.New("S3 base endpoint must not include user info")
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return errors.New("S3 base endpoint must not include a query or fragment")
	}
	return nil
}

// Load creates an AWS-backed object store using the SDK default configuration
// and credential chain.
func Load(ctx context.Context, options ClientOptions) (*Backend, error) {
	if ctx == nil {
		return nil, errors.New("AWS client context is nil")
	}
	if err := options.Validate(); err != nil {
		return nil, err
	}

	loadOptions := make([]func(*sdkconfig.LoadOptions) error, 0, 2)
	if options.Region != "" {
		loadOptions = append(loadOptions, sdkconfig.WithRegion(options.Region))
	}
	if options.Profile != "" {
		loadOptions = append(loadOptions, sdkconfig.WithSharedConfigProfile(options.Profile))
	}
	awsConfig, err := sdkconfig.LoadDefaultConfig(ctx, loadOptions...)
	if err != nil {
		return nil, fmt.Errorf("load AWS configuration: %w", err)
	}

	client := s3.NewFromConfig(awsConfig, func(s3Options *s3.Options) {
		s3Options.UsePathStyle = options.UsePathStyle
		if options.BaseEndpoint != "" {
			s3Options.BaseEndpoint = sdkaws.String(options.BaseEndpoint)
		}
	})
	return New(client)
}

// Backend translates project-owned requests to AWS SDK calls.
type Backend struct {
	client APIClient
}

func New(client APIClient) (*Backend, error) {
	if client == nil || (reflect.ValueOf(client).Kind() == reflect.Ptr && reflect.ValueOf(client).IsNil()) {
		return nil, errors.New("AWS S3 API client is nil")
	}
	return &Backend{client: client}, nil
}
