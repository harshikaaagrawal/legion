package api

// 20261207092854 plan-stored-file: `POST /legion/v1/plans/register` refuses a version of the
// document it names that Dispatch serves as a stored file's bytes with the new
// `409 PLAN_VERSION_STORED_FILE`. Previously, non-JSON bytes failed as `502 DISPATCH_FAILED` and
// asked for the same call again, while JSON bytes were decoded as plan response data. Dispatch
// serves every version of a file or an image as its bytes under `Content-Disposition: attachment`,
// whatever their type, including versions retained after a Markdown upload made the file a
// document. The daemon refuses that answer before reading its body (dispatch.ErrStoredFile).
// Repeating the read cannot turn those stored bytes into a Markdown version.
// The refusal names the version, says it is a stored file's bytes and not Markdown, and asks for a
// version of the plan written as Markdown; it records nothing, as every refusal of the route does.
// Every other answer of the route, and the order in which it checks them, stays as it was.
//
// No shape of a request or an answer moves: the refusal is a Failure, `code` and `error`, as every
// other refusal is, so the entry adds no row to any table. A plugin of an older contract reads the
// code as any refusal it does not branch on, and the `legion` tool hands the refusal's `error` to
// its agent whole.
const planStoredFileContract = 20261207092854

func init() {
	registerEntry(contractEntry{id: planStoredFileContract, slug: "plan-stored-file"})
}
