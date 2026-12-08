# The pgvector_textsearch_image filter, kept by hand: gates ci-image-build.yaml's build of the pgvector-textsearch image; .github/scripts/check-image-trigger-paths.sh proves it covers every file the build reads.
EXCLUDED = excluded('pgvector_textsearch_image', "gates ci-image-build.yaml's build of the pgvector-textsearch image; .github/scripts/check-image-trigger-paths.sh proves it covers every file the build reads", [
    '.github/workflows/ci.yaml',
    '.github/ci-gates/pgvector-textsearch-image.py',
    '.github/workflows/ci-image-build.yaml',
    '.github/pgvector-textsearch/**',
    '.github/scripts/ci_images.py',
])
