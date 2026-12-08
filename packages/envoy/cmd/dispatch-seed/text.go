package main

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/text"
)

// mentionKinds is every node kind refs/graph.go's nodeRegistry resolves that text can name, in the
// order the seed cycles them, so `refs` holds mentions to each. The one kind left out, `session`,
// has no grammar in text/refs.go - no `dispatch://` reference names a session - so the one
// mention to a session is written into `refs` directly (writeSessionMention).
var mentionKinds = []string{
	"issue", "artifact", "ask", "comment", "message", "component", "block", "ask_block",
	"comment_block", "message_block",
}

// buildMentionTargets lists the asks and comments a reference can name. A reference to an ask or
// a comment carries its owner in the path, and the owner this seed's text names is always an
// issue, so the items a document belongs to are left out.
func (p *seedPlan) buildMentionTargets() {
	for index, ask := range p.asks {
		if ask.Issue >= 0 {
			p.issueAsks = append(p.issueAsks, index)
		}
	}
	for index, comment := range p.comments {
		if comment.Issue >= 0 {
			p.issueComments = append(p.issueComments, index)
		}
	}
}

// documentReference is the `dispatch://` reference naming document index: an issue's spec by its
// own path, any other document of an issue or a project by `artifact/<slug>`.
func (p *seedPlan) documentReference(index int) string {
	document := p.documents[index]
	if document.Primary {
		return "dispatch://" + p.issues[document.Issue].Key + "/spec"
	}
	if document.Issue >= 0 {
		return "dispatch://" + p.issues[document.Issue].Key + "/artifact/" + document.Slug
	}
	return "dispatch://" + p.projects[document.Project].Key + "/artifact/" + document.Slug
}

// mentionText is the reference the nth mention of kind kindIndex writes. Cycling the kinds and
// the targets spreads the mentions over every arm the backlink count reads and over many targets,
// so no one node carries them all.
func (p *seedPlan) mentionText(kindIndex, nth int) string {
	kind := mentionKinds[kindIndex]
	// At the smallest scales all asks or comments can belong to documents rather than issues.
	if len(p.issueAsks) == 0 && (kind == "ask" || kind == "ask_block") ||
		len(p.issueComments) == 0 && (kind == "comment" || kind == "comment_block") {
		return p.documentReference(nth % len(p.documents))
	}
	switch kind {
	case "issue":
		return "dispatch://" + p.issues[nth%len(p.issues)].Key
	case "artifact":
		return p.documentReference(nth % len(p.documents))
	case "ask":
		ask := p.asks[p.issueAsks[nth%len(p.issueAsks)]]
		return "dispatch://" + p.issues[ask.Issue].Key + "/ask/" + ask.ID
	case "comment":
		comment := p.comments[p.issueComments[nth%len(p.issueComments)]]
		return "dispatch://" + p.issues[comment.Issue].Key + "/comment/" + comment.ID
	case "message":
		message := p.messages[nth%len(p.messages)]
		return "dispatch://" + p.issues[message.Issue].Key + "/message/" + message.ID
	case "component":
		component := p.components[nth%len(p.components)]
		return "dispatch://" + p.projects[component.Project].Key + "/component/" + component.ID
	case "block":
		return p.documentReference(nth%len(p.documents)) + "#b-" + text.EncodeBlockID(firstParagraphBlock)
	case "ask_block":
		ask := p.asks[p.issueAsks[nth%len(p.issueAsks)]]
		return "dispatch://" + p.issues[ask.Issue].Key + "/ask/" + ask.ID + "#b-" + askQuestionBlock
	case "comment_block":
		comment := p.comments[p.issueComments[nth%len(p.issueComments)]]
		return "dispatch://" + p.issues[comment.Issue].Key + "/comment/" + comment.ID + "#b-b1"
	default:
		message := p.messages[nth%len(p.messages)]
		return "dispatch://" + p.issues[message.Issue].Key + "/message/" + message.ID + "#b-b1"
	}
}

// firstParagraphBlock is the block id of the first paragraph of every latest version. Every
// latest version is built to one shape (documentMarkdown) and its render mints the block ids in
// document order from a counter of its own (renderVersion), so b1 is the heading of every
// document and b2 its first paragraph: a mention naming `#b-b2` of a document names a
// block that document holds. The id of a table's body row, which an anchor on a table row names,
// is read off the rendered tree instead (renderVersion), because a table's rows carry ids the
// renderer reports no offset for.
const firstParagraphBlock = "b2"

// documentMarkdown uses the same block layout for every indexed version of a document. Only
// the latest version carries citations. Unindexed historical versions contain prose alone.
func (p *seedPlan) documentMarkdown(index, version int, random *rand.Rand, bytes int, indexed bool) string {
	document := p.documents[index]
	latest := version == document.Versions
	var builder strings.Builder
	builder.Grow(bytes + 512)
	builder.WriteString("# ")
	builder.WriteString(p.vocabulary.phrase(random, 5))
	builder.WriteString("\n\n")
	if !indexed {
		for paragraph := range paragraphsPerVersion {
			if paragraph > 0 {
				builder.WriteString("\n\n")
			}
			p.vocabulary.paragraph(&builder, random, bytes/paragraphsPerVersion)
		}
		builder.WriteString("\n")
		return builder.String()
	}
	var mentions []string
	if latest {
		mentions = p.documentMentions(index)
	}
	headMentions := len(mentions)
	if p.sizes.expertPress {
		// The first two citations, including both chain links, stay in the original head.
		// Put the rest after the tables, where they cannot move a table-row anchor.
		headMentions = min(len(mentions), max(2, len(mentions)-document.Tail))
	}
	paragraphBytes := bytes / (paragraphsPerVersion + document.Tail)
	writeParagraph := func(citation int) {
		if citation < len(mentions) {
			builder.WriteString(mentions[citation])
			builder.WriteByte(' ')
		}
		p.vocabulary.paragraph(&builder, random, paragraphBytes)
	}
	for paragraph := range paragraphsPerVersion {
		if paragraph > 0 {
			builder.WriteString("\n\n")
		}
		if paragraph < headMentions {
			writeParagraph(paragraph)
		} else {
			writeParagraph(len(mentions))
		}
	}
	for range tablesPerVersion {
		builder.WriteString("\n\n| ")
		builder.WriteString(p.vocabulary.phrase(random, 2))
		builder.WriteString(" | ")
		builder.WriteString(p.vocabulary.phrase(random, 2))
		builder.WriteString(" |\n| --- | --- |\n| ")
		builder.WriteString(p.vocabulary.phrase(random, 3))
		builder.WriteString(" | ")
		builder.WriteString(p.vocabulary.phrase(random, 3))
		builder.WriteString(" |")
	}
	for paragraph := range document.Tail {
		builder.WriteString("\n\n")
		writeParagraph(headMentions + paragraph)
	}
	builder.WriteString("\n")
	return builder.String()
}

// documentMentions is the references the latest version of document index writes, one per
// paragraph. A document of a chain names the next document of its chain and a block of it, which
// is the artifact-to-artifact and artifact-to-block chain main's closure statement walked
// (chainLength); every other document that carries a mention names one node of one kind.
func (p *seedPlan) documentMentions(index int) []string {
	document := p.documents[index]
	if p.sizes.expertPress {
		return p.expertPressDocumentMentions(index)
	}
	if document.Chain >= 0 {
		return []string{
			p.documentReference(document.Chain),
			p.documentReference(document.Chain) + "#b-" + text.EncodeBlockID(firstParagraphBlock),
		}
	}
	if share(index, len(p.documents), p.sizes.DocumentMentions) == 0 {
		return nil
	}
	return []string{p.mentionText(index%len(mentionKinds), index)}
}

// expertPressDocumentMentions fills two budgets. Distinct canonical targets give the document
// its refs; repeating those targets in separate paragraphs adds only block_refs.
func (p *seedPlan) expertPressDocumentMentions(index int) []string {
	s := p.sizes
	distinct := share(index, s.Documents, s.DocumentMentions)
	repeats := share(index, s.Documents, s.DocumentBlockRefs-s.DocumentMentions)
	mentions := make([]string, 0, distinct+repeats)
	if chain := p.documents[index].Chain; chain >= 0 {
		target := p.documentReference(chain)
		mentions = append(mentions, target, refs.BlockRef(target, firstParagraphBlock))
	}
	if index == p.hub {
		for _, project := range p.expertPressPrivateProjects() {
			if project.Issues > 0 {
				mentions = append(mentions, "dispatch://"+p.issues[project.FirstIssue].Key)
			}
		}
	}
	for slot := 0; len(mentions) < distinct; slot++ {
		kind := (index + slot) % len(mentionKinds)
		target := p.mentionText(kind, index+1+slot/len(mentionKinds))
		// documentReference gives one spelling per document and block; the other kinds use
		// full ids, so equal spellings here are precisely the collisions to skip.
		if !slices.Contains(mentions, target) {
			mentions = append(mentions, target)
		}
	}
	for n := range repeats {
		mentions = append(mentions, mentions[n%distinct])
	}
	return mentions
}

// itemBody is the body of a comment or a message: blocks paragraphs, the first of them opening
// with the item's mention when it writes one. Blocks are separated by a blank line, which is what
// itemblocks.Split cuts an item's blocks on.
func (p *seedPlan) itemBody(random *rand.Rand, blocks int, mention string, bytes int) string {
	var builder strings.Builder
	builder.Grow(bytes + 256)
	for block := range blocks {
		if block > 0 {
			builder.WriteString("\n\n")
		}
		if block == 0 && mention != "" {
			builder.WriteString(mention)
			builder.WriteByte(' ')
		}
		p.vocabulary.paragraph(&builder, random, bytes/blocks)
	}
	return builder.String()
}

// askQuestion is an ask's question, with its mention when it writes one. The question is a part
// of the ask (refs.AskParts), so a mention it carries is a row of `refs` and a row of
// `ask_block_refs`: the 100,000 mentions of `refs` are twice the 50,000 rows the three block
// mention tables of the documents, the comments and the messages hold, and the parts of the asks
// hold their own beside them.
func (p *seedPlan) askQuestion(random *rand.Rand, mention string, bytes int) string {
	var builder strings.Builder
	if mention != "" {
		builder.WriteString(mention)
		builder.WriteByte(' ')
	}
	p.vocabulary.paragraph(&builder, random, bytes)
	return builder.String()
}

// askOptions is the options an ask offers. A label is four words, long enough that two options of
// one ask do not draw the same text, which the API refuses (validateAskOptions). Every other
// option carries a description, so the data set holds both readings of an option's part text:
// "<label> — <description>" and the label alone (refs.AskParts).
func (p *seedPlan) askOptions(random *rand.Rand, count int) []model.AskOption {
	options := make([]model.AskOption, count)
	for index := range options {
		options[index].Label = p.vocabulary.phrase(random, 4)
		if index%2 == 0 {
			options[index].Description = p.vocabulary.phrase(random, 8)
		}
	}
	return options
}

// anchorJSON is the stored anchor of an anchored ask or comment: the document it is in, the block
// it fell on and the version it was taken at, as model.Anchor spells them. A table-row anchor
// names the table's body row, which is the anchor the document edit reads refuse to delete.
func anchorJSON(documentID, blockID string, version int, quote string) string {
	return fmt.Sprintf(
		`{"artifact_id":%q,"block_id":%q,"mark_id":%q,"version":%d,"quote":%q,"orphaned":false}`,
		documentID, blockID, "mark-"+blockID+"-"+documentID[:8], version, quote)
}
