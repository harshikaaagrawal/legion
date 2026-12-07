# The check_azure_cli_lock_test filter's gate: what job test reads.
GATE = harness("check_azure_cli_lock_test", "Test the Azure CLI lock check", f"{SCRIPTS}/check-azure-cli-lock.test.sh", [
    (f"{SCRIPTS}/check-azure-cli-lock.sh", "the script under test"),
    ("packages/daemon/docker/azure-cli/requirements.in", "every case copies it into its fixture, and the first passes over it as it stands"),
    ("packages/daemon/docker/azure-cli/requirements.txt", "every case copies it into its fixture, and the first passes over it as it stands"),
])
