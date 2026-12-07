package storetest

import (
	"fmt"
	"os"
	"os/exec"
	"testing"
)

// What TestMain finds and makes once for the test binary, from which ownServer starts each server
// of a test's own. The child TestABuilderBehindAHeldTemplateLockGivesUpNamingIt runs sets none of
// them, and calls no ownServer.
var (
	// pristineData is the untouched data directory: initdb made it with ownServer's settings, and no
	// server ever starts on it, so each copy ownServer makes of it is a cluster no server has run
	// yet, as one a fresh initdb made would be.
	pristineData string
	// ownServerPostgres is the path of postgres, from the directory the initdb that made
	// pristineData came from (serverPrograms), so the server and its data are of one major.
	ownServerPostgres string
	// ownServerErr is why TestMain made no untouched data directory, which ownServer reports to each
	// test that asks it for a server: a serverUnavailable, naming a missing program or a root
	// process, skips the test (testdb.SkipOutsideCI), and any other error, such as initdb's with
	// what it wrote, fails it.
	ownServerErr error
)

// TestMain is the package's one. Before any test runs, it has initdb make the one untouched data
// directory ownServer copies for each server it starts, in a directory of the binary's own under
// TMPDIR (storetest-pristine-<digits>), and it removes that directory once every test has run,
// before the binary exits. The tests that call ownServer run in parallel from the binary's
// start, so an initdb of each one's own, or a lazy one run by the first test to ask, would be
// paid inside a test; here it is paid once for the binary, outside every test.
//
// The child TestABuilderBehindAHeldTemplateLockGivesUpNamingIt runs (testwait.RunChild, with
// lockWaitChildURL set) runs that row's child half alone, which calls no ownServer, so there
// TestMain makes no directory and only runs the tests. A binary that a kill, a test's panic or go
// test's alarm (-timeout) ends leaves the directory behind; it can go once the binary has exited.
func TestMain(m *testing.M) { os.Exit(runWithAPristineDataDirectory(m)) }

// runWithAPristineDataDirectory makes the untouched data directory, runs the tests and removes the
// directory whatever they did, and answers m.Run's code for TestMain to exit with. The removal is
// deferred, so it runs before that exit.
func runWithAPristineDataDirectory(m *testing.M) int {
	if os.Getenv(lockWaitChildURL) != "" {
		return m.Run()
	}
	dir, postgres, err := makePristineData()
	if dir != "" {
		defer os.RemoveAll(dir)
	}
	pristineData, ownServerPostgres, ownServerErr = dir, postgres, err
	return m.Run()
}

// makePristineData has initdb make the untouched data directory, with trust authentication, UTF8
// and the C locale whatever the machine's is, syncing nothing to disk (--no-sync), and answers it
// with the path of postgres. Where it made none it answers why: a serverUnavailable for a program
// that is missing or a process that runs as root, which both programs refuse, and an error for any
// other failure, initdb's with what it wrote. A directory initdb failed in is answered with the
// error, so that TestMain removes it too.
func makePristineData() (dir, postgres string, err error) {
	initdb, postgres, err := serverPrograms()
	if err != nil {
		return "", "", err
	}
	if os.Geteuid() == 0 {
		return "", "", serverUnavailable("a Postgres server of the test's own cannot start: the test runs as root, and initdb and postgres refuse to run as root")
	}
	dir, err = os.MkdirTemp("", "storetest-pristine-")
	if err != nil {
		return "", "", fmt.Errorf("make the test binary's untouched data directory: %w", err)
	}
	if out, err := exec.Command(initdb, "-D", dir, "-U", "postgres", "--auth=trust", "-E", "UTF8", "--no-locale", "--no-sync", "--no-instructions").CombinedOutput(); err != nil {
		return dir, "", fmt.Errorf("%s: %v\n%s", initdb, err, out)
	}
	return dir, postgres, nil
}
