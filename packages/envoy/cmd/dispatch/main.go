// Command dispatch serves the Dispatch dashboard and API, signs people in through a Cognito
// sign-in pool or with Google directly, and reads GitHub for the web app as the GitHub App.
package main

func main() {
	startup := prepareStartup()
	defer startup.cancel()
	// Defer the watch end and both NATS closes in main so a boot return also cleans up what it
	// opened. End the watch while its publisher can still delete the consumer, then close the
	// agent-stream connection, then the publisher.
	closeStream, closeNATS := startup.connectMessageBus()
	defer closeNATS()
	defer closeStream()
	startup.openDatabase()
	startup.prepareServices()
	restoreDecidedWordings(startup.ctx, startup.documentService, decidedWordingRestoreTimeout)
	fillReviewContentHashes(startup.ctx, startup.database.Pool, reviewContentHashFillTimeout)
	renameRepositories(startup.ctx, startup.database.Pool, startup.renamePairs, startup.renamesErr, repoRenamePassTimeout)
	startup.startServiceTokens()
	startup.configureRuntime()
	startup.openLeasePool()
	startup.reserveLeases()
	if !startup.buildAppContext() {
		return
	}
	startup.startOutbox()
	startup.configureWakes()
	startup.startStoreLoops()
	closeWatch := startup.startGitHubLoops()
	defer closeWatch()
	waitIntakes := startup.startDelivery()
	if startup.natsClient != nil {
		// A stop before serving (the admission wait in serve, below) returns without shutdown, and
		// a panic before serving unwinds past it, so the intakes are stopped here too; after
		// shutdown has waited for them, this returns at once.
		defer stopIntakesOnExit(startup.cancel, waitIntakes)
	}
	startup.prepareServer()
	startup.startLateBackgroundLoops()
	startup.serve()
}
