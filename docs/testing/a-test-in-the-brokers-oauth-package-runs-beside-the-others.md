# A test in the broker's `oauth` package runs beside the others

`packages/envoy/internal/cipher/oauth` holds to [the rule above](a-test-in-a-package-whose-tests-run-beside-each-other.md#a-test-in-a-package-whose-tests-run-beside-each-other) as the broker's [`requests`, `api` and `cmd/cipherd` packages](a-test-in-the-brokers-requests-api-or-cmdcipherd-package-runs-beside-the-others.md#a-test-in-the-brokers-requests-api-or-cmdcipherd-package-runs-beside-the-others) do, and its `TestMain` runs 4 at once (`oauthTestParallelism`), the runner's core count, as theirs do.
Each test already has a database of its own (`storetest.URL`) and servers of its own.
Its serial tests change the default logger (`logtest.SetDefault`, directly or through `capturedLog`), and each says so on its first line.
Its `TestMain` also puts the default transport under `sharedTransport`, since product code in its test binary sends on that transport beside other tests' servers ("[A request on `http.DefaultTransport` beside other tests' servers](a-request-on-httpdefaulttransport-beside-other-tests-servers.md#a-request-on-httpdefaulttransport-beside-other-tests-servers)").
