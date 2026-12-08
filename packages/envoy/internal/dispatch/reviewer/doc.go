// Package reviewer is the model component for rewriting a text from Dispatch's record for its
// reader (Rewrite) and defining words a person selected in it (Define).
//
// Every input a model call reads is built here: Dispatch's record of a text (Record, built from
// the store by BuildRecord), the rule sets (RuleSet), the prompts (prompts/) and the side
// questions Dispatch puts to the writer session (RewriteQuestion, DefineQuestion). The rules text
// is skills/plain-words, read from package plainwords, never copied here.
//
// The component reads no session text. Its functions take Dispatch's record of a text, which
// holds only texts that Dispatch stores for people to read, and the writer session's answer to
// one side question: text the agent wrote for a person, as any Dispatch text is. No function here
// takes a transcript, a session's turns or an export of them.
//
// Every model call goes through the caller's share of the deployment's pacer (modelpace) and
// agentloop.Run, with the model the caller chose (Model), and each result names, for each call,
// the deployment the request named and the model id the provider served (Call).
package reviewer
