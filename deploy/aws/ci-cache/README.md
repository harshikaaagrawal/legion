# Legion CI's remote cache in AWS

`Pulumi.yaml` holds the AWS side of the Bazel remote cache that `ci.yaml` reads and `cache-upload.yaml` writes, and the Actions secrets that name it:

- the cache bucket in `us-east-1`: all four Block Public Access settings on, Object Ownership `BucketOwnerEnforced`, SSE-S3, versioning off, no bucket policy;
- its lifecycle rules, which delete only objects the upload job tagged `legion-expire=yes`;
- the logs bucket, in the same account and region: the same four blocks, ownership and encryption, a lifecycle rule that deletes each object after 45 days, and a bucket policy that lets S3's logging service write for the cache bucket alone;
- the cache bucket's server access logging into the logs bucket, under a prefix of the cache bucket's name, partitioned by the day of each request;
- the tag `legion-ci-cache=cache` on both buckets, activated as a cost allocation tag, so the bill and Cost Explorer show the cache's charges apart;
- the IAM OIDC provider for `https://token.actions.githubusercontent.com`, audience `sts.amazonaws.com`;
- the writer role: `.github/workflows/cache-upload.yaml` at `refs/heads/main` alone may assume it;
- the reader role: the jobs of `ci.yaml` and of the `ci-job-*.yaml` workflows it calls, on this repository's pull requests, merge groups, `main`, `scratch/` branches and the merge bot's `automation/merge-bot/` branches, may assume it, to read and list;
- the check role: Legion's check pods assume it with a Google ID token, to read the buckets, their settings, the access logs, the three roles and the bill, and to delete cache objects until 2027-01-31;
- the Actions secrets `LEGION_CACHE_BUCKET`, `LEGION_CACHE_REGION`, `LEGION_CACHE_READER_ROLE` and `LEGION_CACHE_WRITER_ROLE`.

Every role holds a credential for at most 3600 seconds.

The four tagged lifecycle rules carry `ObjectSizeGreaterThan: 0` inside their `Filter.And`, which the AWS provider adds; a tagged object of 0 bytes therefore never expires.

AWS refuses to activate a cost allocation tag until its billing data has seen the key, up to 24 hours after a resource first carries it, and takes up to 24 more to apply it to the bill. Until AWS lists the key (`aws ce list-cost-allocation-tags --tag-keys legion-ci-cache --profile personal`), `pulumi up` fails at `cost-tag` and starts no other change after that failure: run `pulumi up --continue-on-error` until then, and a plain `pulumi up` once the key is listed.

## Running it

It runs from the owner's machine, with the AWS CLI profile `personal` signed in to the account that holds the cache, and a GitHub token that can write cybermonklabs/legion's Actions secrets:

```sh
cd deploy/aws/ci-cache
# The state bucket is the account's one bucket tagged purpose=pulumi-state.
state_bucket=$(for b in $(aws s3api list-buckets --profile personal --query 'Buckets[].Name' --output text); do
  aws s3api get-bucket-tagging --bucket "$b" --profile personal \
    --query "TagSet[?Key=='purpose'].Value" --output text 2>/dev/null | grep -qx pulumi-state && echo "$b"
done)
export PULUMI_BACKEND_URL="s3://$state_bucket?region=us-east-1&awssdk=v2&profile=personal"
pulumi stack select prod
pulumi preview --diff
GITHUB_TOKEN=$(gh auth token) pulumi up
pulumi stack output --show-secrets   # the buckets, the region and the three role ARNs
```

The provider names the `personal` profile and refuses any account but `unpublished.awsAccount`, so a shell signed in elsewhere changes nothing.

## State and secrets

The stack's state is in an S3 bucket of the same account, with versioning on, so every earlier state can be read back.
The names and ids this public repository does not show are encrypted leaves of the `unpublished` config object in `Pulumi.prod.yaml`, under the KMS key `alias/pulumi-secrets`: `awsAccount`, `bucket`, `logsBucket`, `writerRole`, `readerRole`, `checkRole` and `checkRoleGoogleSubject`.
`pulumi config get --path unpublished.<leaf>` prints one.
They are leaves of an object because Pulumi YAML reads a top-level config value that looks like a number as a float64, whatever its declared type, and rounds a 21-digit id.

The state bucket and the key are not in the stack, since the stack's state cannot live in a bucket the stack makes.
They were made once with:

```sh
P="--profile personal --region us-east-1"
: "${STATE_BUCKET:?set STATE_BUCKET to the name of the new state bucket}"
aws s3api create-bucket --bucket "$STATE_BUCKET" $P
aws s3api put-bucket-tagging --bucket "$STATE_BUCKET" $P --tagging 'TagSet=[{Key=purpose,Value=pulumi-state}]'
aws s3api put-public-access-block --bucket "$STATE_BUCKET" $P \
  --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-ownership-controls --bucket "$STATE_BUCKET" $P \
  --ownership-controls 'Rules=[{ObjectOwnership=BucketOwnerEnforced}]'
aws s3api put-bucket-versioning --bucket "$STATE_BUCKET" $P --versioning-configuration Status=Enabled
aws s3api put-bucket-encryption --bucket "$STATE_BUCKET" $P \
  --server-side-encryption-configuration '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"},"BucketKeyEnabled":true}]}'
key=$(aws kms create-key $P --description 'Pulumi stack secrets' --query KeyMetadata.KeyId --output text)
aws kms enable-key-rotation --key-id "$key" $P
aws kms create-alias --alias-name alias/pulumi-secrets --target-key-id "$key" $P
```
