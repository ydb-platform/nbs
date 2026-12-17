package persistence

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/tasks/errors"

	"github.com/aws/aws-sdk-go/aws"
	aws_s3 "github.com/aws/aws-sdk-go/service/s3"
)

////////////////////////////////////////////////////////////////////////////////

// Lists one page of keys. An empty next token indicates the end of the listing.
func (c *S3Client) ListObjectKeys(
	ctx context.Context,
	bucket string,
	prefix string,
	token string,
) (keys []string, nextToken string, err error) {

	ctx = withComponentLoggingField(ctx)
	ctx, cancel := context.WithTimeout(ctx, c.callTimeout)
	defer cancel()

	defer c.metrics.StatCall(ctx, "ListObjectsV2", bucket, prefix)(&err)

	input := &aws_s3.ListObjectsV2Input{
		Bucket:  aws.String(bucket),
		Prefix:  aws.String(prefix),
		MaxKeys: aws.Int64(int64(c.listObjectsMaxKeys)),
	}
	if token != "" {
		input.ContinuationToken = aws.String(token)
	}

	page, err := c.s3.ListObjectsV2WithContext(ctx, input)
	if err != nil {
		return nil, "", wrapError(err)
	}

	if aws.BoolValue(page.IsTruncated) {
		nextToken = aws.StringValue(page.NextContinuationToken)
		if nextToken == "" || nextToken == token {
			return nil, "", errors.NewNonRetriableErrorf(
				"S3 listing returned no continuation progress",
			)
		}
	}

	for _, object := range page.Contents {
		keys = append(keys, aws.StringValue(object.Key))
	}

	return keys, nextToken, nil
}
