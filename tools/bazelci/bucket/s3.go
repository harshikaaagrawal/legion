package bucket

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

// contentType is the type of every object the upload writes, as bazel-remote's S3 proxy writes its
// own.
const contentType = "application/octet-stream"

// S3 is the bucket in Amazon S3, through aws-sdk-go-v2's client. Each call is one try: the client's
// own retries are off, so WithRetry's are the only ones, and every request goes through the
// *http.Client the S3 was made with. A write is one PutObject request, so its bytes are sent once
// per try.
type S3 struct {
	client *s3.Client
	bucket string
}

// S3Options say which bucket an S3 reaches, and how.
type S3Options struct {
	Bucket string
	Region string
	// Endpoint is the base URL of a stand-in of S3, which the client addresses by path
	// (<endpoint>/<bucket>/<key>), since a loopback stand-in has no DNS name for each bucket;
	// empty for AWS's own endpoint of Region, which the client addresses by host.
	Endpoint    string
	Credentials aws.CredentialsProvider
	// HTTPClient sends every request, so a recorder of the job's requests wraps its transport.
	HTTPClient *http.Client
}

// NewS3 is the client of the bucket o names.
func NewS3(o S3Options) *S3 {
	opts := s3.Options{
		Region:      o.Region,
		Credentials: o.Credentials,
		HTTPClient:  plainBodies{o.HTTPClient},
		Retryer:     aws.NopRetryer{},
		// No checksum of the client's own: each blob's SHA-256 is checked against its name before
		// the upload writes it, and a request that carries none is the request the stand-in reads.
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	}
	if o.Endpoint != "" {
		opts.BaseEndpoint = aws.String(o.Endpoint)
		opts.UsePathStyle = true
	}
	return &S3{client: s3.New(opts), bucket: o.Bucket}
}

// EnvironmentCredentials are the credentials aws-actions/configure-aws-credentials exports for the
// job's role: AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and AWS_SESSION_TOKEN. The program reads
// those three alone, not the SDK's whole chain of profiles, files and instance metadata, so the
// job's role is the only identity it can write as. It refuses keys with no session token: a job
// gets a role's session, which expires within the hour, and keys with no token are long-lived.
func EnvironmentCredentials() (aws.CredentialsProvider, error) {
	c := aws.Credentials{
		AccessKeyID: os.Getenv("AWS_ACCESS_KEY_ID"), SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
		SessionToken: os.Getenv("AWS_SESSION_TOKEN"), Source: "environment",
	}
	switch {
	case c.AccessKeyID == "" || c.SecretAccessKey == "":
		return nil, errors.New("no AWS credentials: AWS_ACCESS_KEY_ID or AWS_SECRET_ACCESS_KEY is empty")
	case c.SessionToken == "":
		return nil, errors.New("no AWS session: AWS_SESSION_TOKEN is empty, and the program takes a role's session alone, not long-lived keys")
	}
	return aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) { return c, nil }), nil
}

// plainBodies hands net/http each request body with only Read and Close. smithy-go v1.28.6 closes
// a request's body once the response's headers are in, and its body's WriteTo then answers io.EOF,
// which net/http's HTTP/1.1 transport, reading the body once more after its Content-Length bytes,
// takes as a failed write: it closes the connection while the answer is read, and an answered
// write fails. S3 answers over HTTP/1.1. packages/envoy/awsbody holds the whole account and a test
// that reproduces it.
type plainBodies struct {
	client *http.Client
}

func (p plainBodies) Do(req *http.Request) (*http.Response, error) {
	if req.Body != nil && req.Body != http.NoBody {
		sent := *req
		sent.Body = struct{ io.ReadCloser }{req.Body}
		req = &sent
	}
	return p.client.Do(req)
}

// errRequestTimeout is S3's 400 with the code RequestTimeout, its answer to a request whose body
// stopped arriving for a while (https://docs.aws.amazon.com/AmazonS3/latest/API/ErrorResponses.html):
// another try can change it, so WithRetry tries the call again.
var errRequestTimeout = errors.New("S3 timed out the request's body (400 RequestTimeout)")

// answer maps the client's error to the package's: ErrNotExist for a key S3 does not hold,
// ErrExists for 412, errRequestTimeout for S3's RequestTimeout, an *HTTPError for another status,
// and the error as it is where no answer came, which the SDK also gives as a response error, of
// status 0.
func answer(err error) error {
	if err == nil {
		return nil
	}
	var noKey *types.NoSuchKey
	var notFound *types.NotFound
	var api smithy.APIError
	isAPI := errors.As(err, &api)
	switch {
	case errors.As(err, &noKey) || errors.As(err, &notFound) || isAPI && api.ErrorCode() == "NoSuchKey":
		return fmt.Errorf("%w: %v", ErrNotExist, err)
	case isAPI && api.ErrorCode() == "RequestTimeout":
		return fmt.Errorf("%w: %v", errRequestTimeout, err)
	}
	switch status := statusOf(err); status {
	case 0:
		return err
	case http.StatusPreconditionFailed:
		return fmt.Errorf("%w: %v", ErrExists, err)
	default:
		return &HTTPError{Code: status, Err: err}
	}
}

// statusOf is the HTTP status of the answer err carries, 0 where it carries none.
func statusOf(err error) int {
	var resp *awshttp.ResponseError
	if !errors.As(err, &resp) || resp.Response == nil || resp.Response.Response == nil {
		return 0
	}
	return resp.HTTPStatusCode()
}

func (c *S3) Attrs(ctx context.Context, name string) (Attrs, error) {
	out, err := c.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &c.bucket, Key: &name})
	if err != nil {
		return Attrs{}, answer(err)
	}
	return Attrs{
		Name: name, Size: aws.ToInt64(out.ContentLength), Modified: aws.ToTime(out.LastModified),
		ContentType: aws.ToString(out.ContentType), Metadata: out.Metadata,
	}, nil
}

func (c *S3) Read(ctx context.Context, name string) ([]byte, error) {
	out, err := c.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &c.bucket, Key: &name})
	if err != nil {
		return nil, answer(err)
	}
	defer out.Body.Close()
	b, err := io.ReadAll(out.Body)
	return b, answer(err)
}

func (c *S3) List(ctx context.Context, prefix string) ([]Attrs, error) {
	var list []Attrs
	pages := s3.NewListObjectsV2Paginator(c.client, &s3.ListObjectsV2Input{Bucket: &c.bucket, Prefix: &prefix})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, answer(err)
		}
		for _, o := range page.Contents {
			list = append(list, Attrs{Name: aws.ToString(o.Key), Size: aws.ToInt64(o.Size), Modified: aws.ToTime(o.LastModified)})
		}
	}
	return list, nil
}

func (c *S3) Put(ctx context.Context, name string, body Body, meta Meta) error {
	return c.write(ctx, name, body, meta, false)
}

func (c *S3) Create(ctx context.Context, name string, body Body, meta Meta) error {
	return c.write(ctx, name, body, meta, true)
}

// write puts the object in one request, as a conditional create (If-None-Match: *) where create
// is set.
func (c *S3) write(ctx context.Context, name string, body Body, meta Meta, create bool) error {
	r, size, err := body.open()
	if err != nil {
		return err
	}
	defer r.Close()
	read := &bodyReader{r: r}
	in := &s3.PutObjectInput{
		Bucket: &c.bucket, Key: &name, Body: read, ContentLength: aws.Int64(size),
		ContentType: aws.String(contentType), Metadata: meta.Metadata(),
	}
	if tagging := meta.Tagging(); tagging != "" {
		in.Tagging = aws.String(tagging)
	}
	if create {
		in.IfNoneMatch = aws.String("*")
	}
	_, err = c.client.PutObject(ctx, in)
	if err != nil && read.err != nil {
		return localError{read.err}
	}
	return answer(err)
}

// bodyReader keeps a write's failure to read its own bytes apart from the upload's.
type bodyReader struct {
	r   io.ReadSeeker
	err error
}

func (b *bodyReader) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	if err != nil && err != io.EOF {
		b.err = err
	}
	return n, err
}

func (b *bodyReader) Seek(offset int64, whence int) (int64, error) {
	return b.r.Seek(offset, whence)
}

// CopyOntoItself copies the object onto itself. S3 refuses such a copy where it changes nothing
// ("This copy request is illegal because it is trying to copy an object to itself without
// changing the object's metadata, storage class, website redirect location or encryption
// attributes"), so it replaces the metadata, with the object's own (MetadataDirective REPLACE),
// and copies its tags (TaggingDirective COPY), as bazel-remote's S3 proxy refreshes an object
// (UpdateModificationTimestamp, ReplaceMetadata).
func (c *S3) CopyOntoItself(ctx context.Context, a Attrs) error {
	_, err := c.client.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket: &c.bucket, Key: &a.Name, CopySource: aws.String(c.bucket + "/" + escapeKey(a.Name)),
		MetadataDirective: types.MetadataDirectiveReplace, ContentType: aws.String(a.ContentType), Metadata: a.Metadata,
		TaggingDirective: types.TaggingDirectiveCopy,
	})
	return answer(err)
}

// escapeKey URL-encodes each segment of a key, as x-amz-copy-source takes it.
func escapeKey(key string) string {
	segments := strings.Split(key, "/")
	for i, s := range segments {
		segments[i] = url.PathEscape(s)
	}
	return strings.Join(segments, "/")
}
