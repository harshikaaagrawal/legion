# The browser_image filter, kept by hand: gates ci-image-build.yaml's build of the browser image; .github/scripts/check-image-trigger-paths.sh proves it covers every file the build reads.
EXCLUDED = excluded('browser_image', "gates ci-image-build.yaml's build of the browser image; .github/scripts/check-image-trigger-paths.sh proves it covers every file the build reads", [
    '.github/workflows/ci.yaml',
    '.github/ci-gates/browser-image.py',
    '.github/workflows/ci-image-build.yaml',
    '.github/docker/**',
    '.github/scripts/ci_images.py',
])
