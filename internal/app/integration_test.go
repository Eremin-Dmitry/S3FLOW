//go:build integration

package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	sdkaws "github.com/aws/aws-sdk-go-v2/aws"
	sdkconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/Eremin-Dmitry/s3flow/internal/build"
)

const defaultIntegrationSize = 65*1024*1024 + 17

func TestLiveS3UploadDownload(t *testing.T) {
	bucket := strings.TrimSpace(os.Getenv("S3FLOW_INTEGRATION_BUCKET"))
	if bucket == "" {
		t.Skip("S3FLOW_INTEGRATION_BUCKET is not set")
	}
	region := strings.TrimSpace(os.Getenv("AWS_REGION"))
	if region == "" {
		region = "us-east-1"
		t.Setenv("AWS_REGION", region)
	}
	endpoint := strings.TrimSpace(os.Getenv("S3FLOW_S3_ENDPOINT"))
	pathStyle, err := strconv.ParseBool(withIntegrationDefault(
		os.Getenv("S3FLOW_S3_PATH_STYLE"),
		"false",
	))
	if err != nil {
		t.Fatalf("parse S3FLOW_S3_PATH_STYLE: %v", err)
	}
	createBucket, err := strconv.ParseBool(withIntegrationDefault(
		os.Getenv("S3FLOW_INTEGRATION_CREATE_BUCKET"),
		"false",
	))
	if err != nil {
		t.Fatalf("parse S3FLOW_INTEGRATION_CREATE_BUCKET: %v", err)
	}
	size, err := strconv.ParseInt(withIntegrationDefault(
		os.Getenv("S3FLOW_INTEGRATION_SIZE_BYTES"),
		strconv.Itoa(defaultIntegrationSize),
	), 10, 64)
	if err != nil || size <= 0 {
		t.Fatalf("S3FLOW_INTEGRATION_SIZE_BYTES must be a positive integer")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	client := newIntegrationS3Client(t, ctx, region, endpoint, pathStyle)
	if createBucket {
		createIntegrationBucket(t, ctx, client, bucket, region, endpoint)
		t.Cleanup(func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
			defer cleanupCancel()
			if _, cleanupErr := client.DeleteBucket(cleanupCtx, &s3.DeleteBucketInput{
				Bucket: sdkaws.String(bucket),
			}); cleanupErr != nil {
				t.Errorf("delete integration bucket: %v", cleanupErr)
			}
		})
	}

	key := fmt.Sprintf("s3flow-integration/%d.bin", time.Now().UTC().UnixNano())
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
		defer cleanupCancel()
		if _, cleanupErr := client.DeleteObject(cleanupCtx, &s3.DeleteObjectInput{
			Bucket: sdkaws.String(bucket),
			Key:    sdkaws.String(key),
		}); cleanupErr != nil {
			t.Errorf("delete integration object: %v", cleanupErr)
		}
	})

	directory := t.TempDir()
	sourcePath := filepath.Join(directory, "source.bin")
	destinationPath := filepath.Join(directory, "destination.bin")
	source, err := os.OpenFile(sourcePath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("create source: %v", err)
	}
	if err := source.Truncate(size); err != nil {
		_ = source.Close()
		t.Fatalf("size source: %v", err)
	}
	if err := source.Close(); err != nil {
		t.Fatalf("close source: %v", err)
	}
	t.Setenv("S3FLOW_STATE_DIR", filepath.Join(directory, "state"))

	var uploadOutput bytes.Buffer
	var uploadErrors bytes.Buffer
	if err := RunContext(
		ctx,
		[]string{"upload", sourcePath, "s3://" + bucket + "/" + key},
		&uploadOutput,
		&uploadErrors,
		build.Info{Version: "integration"},
	); err != nil {
		t.Fatalf(
			"upload command failed: %v\nstdout:\n%s\nstderr:\n%s",
			err,
			uploadOutput.String(),
			uploadErrors.String(),
		)
	}

	var downloadOutput bytes.Buffer
	var downloadErrors bytes.Buffer
	if err := RunContext(
		ctx,
		[]string{"download", "s3://" + bucket + "/" + key, destinationPath},
		&downloadOutput,
		&downloadErrors,
		build.Info{Version: "integration"},
	); err != nil {
		t.Fatalf(
			"download command failed: %v\nstdout:\n%s\nstderr:\n%s",
			err,
			downloadOutput.String(),
			downloadErrors.String(),
		)
	}

	sourceChecksum := fileSHA256(t, sourcePath)
	destinationChecksum := fileSHA256(t, destinationPath)
	if sourceChecksum != destinationChecksum {
		t.Fatalf(
			"downloaded checksum = %x, want %x",
			destinationChecksum,
			sourceChecksum,
		)
	}
	if !strings.Contains(uploadOutput.String(), "completed") ||
		!strings.Contains(downloadOutput.String(), "completed") {
		t.Fatalf(
			"commands did not report completion\nupload:\n%s\ndownload:\n%s",
			uploadOutput.String(),
			downloadOutput.String(),
		)
	}

	backgroundKey := fmt.Sprintf("s3flow-integration/background-%d.bin", time.Now().UTC().UnixNano())
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), time.Minute)
		defer cleanupCancel()
		if _, cleanupErr := client.DeleteObject(cleanupCtx, &s3.DeleteObjectInput{
			Bucket: sdkaws.String(bucket),
			Key:    sdkaws.String(backgroundKey),
		}); cleanupErr != nil {
			t.Errorf("delete background integration object: %v", cleanupErr)
		}
	})
	binaryPath := filepath.Join(directory, "s3flow")
	build := exec.CommandContext(ctx, "go", "build", "-o", binaryPath, "../../cmd/s3flow")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build integration CLI: %v\n%s", err, output)
	}
	background := exec.CommandContext(
		ctx,
		binaryPath,
		"upload",
		"--background",
		sourcePath,
		"s3://"+bucket+"/"+backgroundKey,
	)
	backgroundOutput, err := background.CombinedOutput()
	if err != nil {
		t.Fatalf("background upload command failed: %v\n%s", err, backgroundOutput)
	}
	match := regexp.MustCompile(`created upload job (job_[A-Za-z0-9_-]+)`).FindSubmatch(backgroundOutput)
	if len(match) != 2 {
		t.Fatalf("background command did not print a job ID:\n%s", backgroundOutput)
	}
	backgroundJobID := string(match[1])
	attach := exec.CommandContext(ctx, binaryPath, "attach", backgroundJobID)
	attachOutput, err := attach.CombinedOutput()
	if err != nil {
		t.Fatalf("attach command failed: %v\n%s", err, attachOutput)
	}
	if !strings.Contains(string(attachOutput), "completed") {
		t.Fatalf("background upload did not complete:\n%s", attachOutput)
	}
	sessions := exec.CommandContext(ctx, binaryPath, "sessions", "--json")
	sessionsOutput, err := sessions.CombinedOutput()
	if err != nil {
		t.Fatalf("sessions command failed: %v\n%s", err, sessionsOutput)
	}
	if !strings.Contains(string(sessionsOutput), `"state": "stopped"`) ||
		!strings.Contains(string(sessionsOutput), backgroundJobID) {
		t.Fatalf("background session was not persisted:\n%s", sessionsOutput)
	}
}

func newIntegrationS3Client(
	t *testing.T,
	ctx context.Context,
	region string,
	endpoint string,
	pathStyle bool,
) *s3.Client {
	t.Helper()
	cfg, err := sdkconfig.LoadDefaultConfig(ctx, sdkconfig.WithRegion(region))
	if err != nil {
		t.Fatalf("load AWS config: %v", err)
	}
	return s3.NewFromConfig(cfg, func(options *s3.Options) {
		options.UsePathStyle = pathStyle
		if endpoint != "" {
			options.BaseEndpoint = sdkaws.String(endpoint)
		}
	})
}

func createIntegrationBucket(
	t *testing.T,
	ctx context.Context,
	client *s3.Client,
	bucket string,
	region string,
	endpoint string,
) {
	t.Helper()
	input := &s3.CreateBucketInput{Bucket: sdkaws.String(bucket)}
	if endpoint == "" && region != "us-east-1" {
		input.CreateBucketConfiguration = &types.CreateBucketConfiguration{
			LocationConstraint: types.BucketLocationConstraint(region),
		}
	}
	if _, err := client.CreateBucket(ctx, input); err != nil {
		t.Fatalf("create integration bucket: %v", err)
	}
}

func fileSHA256(t *testing.T, path string) [sha256.Size]byte {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer file.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		t.Fatalf("hash %s: %v", path, err)
	}
	var sum [sha256.Size]byte
	copy(sum[:], hash.Sum(nil))
	return sum
}

func withIntegrationDefault(value string, fallback string) string {
	if strings.TrimSpace(value) == "" {
		return fallback
	}
	return strings.TrimSpace(value)
}
