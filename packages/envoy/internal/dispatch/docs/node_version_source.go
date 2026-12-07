package docs

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
)

// historyRule is the rule a source view's identities follow: the parse of a stored version's
// own bytes that pmdoc.VersionSource makes, and the paths it gives the version's blocks. It opens
// every projection-only identity (LegacySourceBlock.ID).
const historyRule = "history:v1"

// historyBlockIDPrefix opens every block id historyRule chooses, for a block that has no saved id:
// the block's path follows it (LegacySourceBlock.BlockID).
const historyBlockIDPrefix = "history-v1-p"

// LegacyVersion is a stored document version a source view is built from (BuildLegacySourceView).
type LegacyVersion struct {
	// ArtifactID is the document's id.
	ArtifactID uuid.UUID
	// Number is the version's number, 1 or more.
	Number int
	// RefKey is the document's ref_key, which the store address of each block a saved id names
	// is read under (refs.BlockAddress).
	RefKey string
	// Markdown is the version's markdown exactly as it was stored.
	Markdown string
	// Recovered is each block id a reader recovered for a block the markdown names no id for, from
	// the version's own records alone, keyed by the block's path (pmdoc.SourceBlock.Path): such an
	// id is the version's saved metadata, as an id the markdown names is. A recovered id for a
	// path no block of the version has, or for a block whose markdown names an id, is refused.
	Recovered map[string]string
}

// LegacySourceView is a stored document version read from its own bytes, which no write of the
// document can change: the exact markdown the version stored and every block of its whole parse,
// each with the identity a reader of the version names it by. It is built from the version alone,
// with no random id, no id of a block the document holds today and nothing read from the live
// document, so every read of the version builds the same view, in any process, before or after
// any later write.
type LegacySourceView struct {
	// ArtifactID is the document's id, a UUID in lower case.
	ArtifactID string
	// Number is the version's number.
	Number int
	// Markdown is the version's markdown exactly as it was stored, which each typed block's range
	// indexes (pmdoc.TypedSource).
	Markdown string
	// Blocks is every block of the version's whole parse, in document order, a block ahead of the
	// blocks it holds (pmdoc.VersionSource).
	Blocks []LegacySourceBlock
}

// LegacySourceBlock is one block of a source view: the block as the version's bytes list it, and
// its identity.
//
// A block whose saved id - the id its markdown names, or one recovered for it - names it alone
// has that id as its BlockID and the store's address of that id as its ID (refs.BlockAddress).
// Every other block has a projection-only ID: historyRule, ":", the document's UUID in lower case,
// ":", the version's number, ":p" and the block's path, which holds no `#`, while every store
// address holds one, so it names no block of the store and fails every lookup of one. Such a block
// that has no saved id has as its BlockID the first of historyBlockIDPrefix and its path, then
// that text followed by "-c1", "-c2" and so on, that no saved id of the version and no block
// before it in document order holds. A saved id that names two or more blocks of the version
// (Repeated) stays each one's BlockID, as the version wrote it, and none of them takes the store's
// address: which of them a reference to that id meant is not recorded, so none is the block the
// id addresses.
type LegacySourceBlock struct {
	pmdoc.SourceBlock
	ID       string
	BlockID  string
	Repeated bool
}

// BuildLegacySourceView is the source view of version: its blocks as its bytes list them
// (pmdoc.VersionSource), and the identity of each (LegacySourceBlock), which depends on the
// document, the version's number and its bytes alone. Every saved id is reserved before a block
// id is chosen for any block that has none, so a choice never takes an id the version holds
// further on. It reads and writes nothing. A version the parse refuses is the refusal a stored
// version's blocks give (documentSchemaError): a NewerContentError for an element this build does
// not know, an OutsideSchemaError for any other.
func BuildLegacySourceView(version LegacyVersion) (LegacySourceView, error) {
	artifact := version.ArtifactID.String()
	if version.Number < 1 {
		return LegacySourceView{}, fmt.Errorf("version %d of document %s: a version is 1 or more", version.Number, artifact)
	}
	if version.RefKey == "" {
		return LegacySourceView{}, fmt.Errorf("version %d of document %s names no ref_key to address its saved ids under", version.Number, artifact)
	}
	listed, err := pmdoc.VersionSource(version.Markdown)
	if err != nil {
		return LegacySourceView{}, documentSchemaError(err)
	}
	saved, err := savedBlockIDs(listed, version.Recovered)
	if err != nil {
		return LegacySourceView{}, fmt.Errorf("version %d of document %s: %w", version.Number, artifact, err)
	}
	held := make(map[string]int, len(saved))
	for _, id := range saved {
		if id != "" {
			held[id]++
		}
	}
	projection := historyRule + ":" + artifact + ":" + strconv.Itoa(version.Number) + ":p"
	view := LegacySourceView{ArtifactID: artifact, Number: version.Number, Markdown: version.Markdown, Blocks: make([]LegacySourceBlock, len(listed))}
	for index, block := range listed {
		identity := LegacySourceBlock{SourceBlock: block, ID: projection + block.Path, BlockID: saved[index]}
		switch {
		case identity.BlockID == "":
			identity.BlockID = freeBlockID(historyBlockIDPrefix+block.Path, held)
		case held[identity.BlockID] > 1:
			identity.Repeated = true
		default:
			identity.ID = refs.BlockAddress(version.RefKey, identity.BlockID)
		}
		view.Blocks[index] = identity
	}
	return view, nil
}

// savedBlockIDs is the saved id of each of listed's blocks, "" for one that has none: the id its
// markdown names, or the one recovered names for its path. It refuses a recovered id that is empty,
// names a path no block has, or names a block whose markdown names an id.
func savedBlockIDs(listed []pmdoc.SourceBlock, recovered map[string]string) ([]string, error) {
	saved := make([]string, len(listed))
	matched := 0
	for index, block := range listed {
		saved[index] = block.SavedID
		id, ok := recovered[block.Path]
		if !ok {
			continue
		}
		switch {
		case id == "":
			return nil, fmt.Errorf("the id recovered for block %s is empty", block.Path)
		case block.SavedID != "":
			return nil, fmt.Errorf("an id is recovered for block %s, whose markdown names its id, %q", block.Path, block.SavedID)
		}
		saved[index] = id
		matched++
	}
	if matched != len(recovered) {
		for path := range recovered {
			if !slices.ContainsFunc(listed, func(block pmdoc.SourceBlock) bool { return block.Path == path }) {
				return nil, fmt.Errorf("an id is recovered for block %s, which the version does not hold", path)
			}
		}
	}
	return saved, nil
}

// freeBlockID is candidate, or candidate followed by "-c1", "-c2" and so on, the first that held
// does not hold, which it then holds. held is finite and the counter grows, so it ends.
func freeBlockID(candidate string, held map[string]int) string {
	id := candidate
	for counter := 1; held[id] > 0; counter++ {
		id = candidate + "-c" + strconv.Itoa(counter)
	}
	held[id] = 1
	return id
}

// VersionWithoutMarkdownError is a stored version that holds no markdown, so it has no source view:
// a byte version (File), whose row holds a file's bytes or the hash of the object in the file store
// that holds them, as a file a role-named upload later made a document keeps its earlier versions,
// or a row that holds none of the three, whose type nothing records. Neither is an empty document.
type VersionWithoutMarkdownError struct {
	ArtifactID string
	Number     int
	File       bool
}

func (e *VersionWithoutMarkdownError) Error() string {
	if e.File {
		return fmt.Sprintf("version %d of document %s stores a file's bytes, not markdown", e.Number, e.ArtifactID)
	}
	return fmt.Sprintf("version %d of document %s stores no markdown and no file's bytes", e.Number, e.ArtifactID)
}

// legacyVersionStatement reads version $2 of document $1: its markdown, whether the row records a
// byte version (its bytes, or the hash of the object holding them), and the document's ref_key.
const legacyVersionStatement = `
		select v.markdown, v.content is not null or v.sha256 is not null, a.ref_key
		from artifact_versions v join artifacts a on a.id = v.artifact_id
		where v.artifact_id = $1 and v.number = $2`

// ReadLegacySourceView reads version number of document artifactID through q, a transaction or
// the pool, and builds its source view (BuildLegacySourceView). artifactID is the document's UUID
// in either case; a name that is no UUID is refused before any statement. The type of what the row
// stores decides the answer, not the document's kind today: markdown, an empty one included, is
// read; a row storing no markdown is a VersionWithoutMarkdownError, never an empty document; a
// version the document does not have is pgx.ErrNoRows. It recovers no id from the version's
// records, and it writes nothing: one statement, a read.
func ReadLegacySourceView(ctx context.Context, q Queryer, artifactID string, number int) (LegacySourceView, error) {
	artifact, err := uuid.Parse(artifactID)
	if err != nil {
		return LegacySourceView{}, fmt.Errorf("a version's source view names its document by UUID, not %q: %w", artifactID, err)
	}
	var markdown *string
	var file bool
	var refKey string
	if err := q.QueryRow(ctx, legacyVersionStatement, artifact.String(), number).Scan(&markdown, &file, &refKey); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return LegacySourceView{}, fmt.Errorf("document %s has no version %d: %w", artifact, number, err)
		}
		return LegacySourceView{}, fmt.Errorf("read version %d of document %s: %w", number, artifact, err)
	}
	if markdown == nil {
		return LegacySourceView{}, &VersionWithoutMarkdownError{ArtifactID: artifact.String(), Number: number, File: file}
	}
	return BuildLegacySourceView(LegacyVersion{ArtifactID: artifact, Number: number, RefKey: refKey, Markdown: *markdown})
}
