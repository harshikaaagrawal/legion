package sessionanswers

import "github.com/sjawhar/envoy/internal/dispatch/model"

// Older hosts record this before handoff: Claude Code writes an attempt error, and Oh My Pi
// writes a reply. A generic transport failure is not a command outcome.
const stoppedBeforeCommand = "The message was not sent: this session closed before the command ran."

// Claude Code stores final output as a follow-up to this notice, not as the attempt's reply_id.
const commandWaitingSuffix = " is still running: it waits for the turn this session is in, or for an answer at the session's own terminal. Its output follows in another reply."

const (
	ran      = `'` + string(model.SessionAnswerCommandRan) + `'`
	refused  = `'` + string(model.SessionAnswerCommandRefused) + `'`
	notSent  = `'` + string(model.SessionAnswerCommandNotSent) + `'`
	notKnown = `'` + string(model.SessionAnswerCommandNotKnown) + `'`
)

// legacyReplyOutcome returns only a scalar for a recognized host reply r, or NULL. No
// unframed output is evidence. In particular the model and thinking refusals are specific
// to their command; the output rejection says that Dispatch refused the output, not the run.
// A nameless slash needs Claude's command.run-specific refusal: Oh My Pi can refuse the same
// line as a model prompt, which proves no command outcome.
// Current and older hosts wrap lost mod acknowledgments in "was not run". That proves no refusal.
const legacyReplyOutcome = `case
	when r.body in ('` + stoppedBeforeCommand + `', 'The message was not sent: this session is no longer the one open here.') then ` + notSent + `
	when r.body like 'Your command ran, and Dispatch refused its output: _%' then ` + ran + `
	when cmd.head = '!' then (` + legacyShellOutcome + `)
	when cmd.head = '/' and r.body = 'This message was not run: the mod could not command.run: claude-envoy: $.command.run takes { command, args? } (the command''s name without the slash)' then ` + refused + `
	when r.body in (cmd.head || ' was not run: the mod link is closed',
			cmd.head || ' was not run: the mod link closed before the request was sent')
		or (starts_with(r.body, cmd.head || ' was not run: the mod request ')
			and substr(r.body, length(cmd.head || ' was not run: the mod request ') + 1)
				~ '^[a-z.-]+ was not sent before its [0-9]+ ms timeout$') then ` + notSent + `
	when starts_with(r.body, cmd.head || ' was not run: the mod did not answer ')
		or r.body = cmd.head || ' was not run: the mod link closed before the mod answered' then null
	when r.body = cmd.head || ' runs only in the session''s own terminal; nothing was sent.'
		or (starts_with(r.body, cmd.head || ' was not run: ') and r.body <> cmd.head || ' was not run: ') then ` + refused + `
	when r.body = cmd.head || ' ran in this session and printed nothing.' then ` + ran + `
	when split_part(cmd.head, ':', 1) in ('/model', '/models') then case
		when starts_with(r.body, 'Failed to set model: ') or starts_with(r.body, 'Unknown model: ') then ` + refused + `
		when r.body like 'The session''s model is now _%.' or r.body like 'Model set to _%.'
			or (` + modelQuery + ` and starts_with(r.body, 'Current model: ')) then ` + ran + ` end
	when split_part(cmd.head, ':', 1) = '/effort' then case
		when starts_with(r.body, 'Unknown thinking level: ') then ` + refused + `
		when cmd.head = '/effort' and r.body ~ E'^Invalid argument: [^\\r\\n]+\\. Valid options are: [^\\r\\n]+$' then ` + refused + `
		when r.body like 'The session''s thinking level is now _%.' or r.body like 'Thinking set to _%.'
			or (` + effortQuery + ` and (r.body ~ E'^Thinking: [^\\r\\n]+\\nAvailable: [^\\r\\n]+$'
				or (cmd.head = '/effort' and r.body = 'Usage: /effort <low|medium|high|xhigh|max|auto>'))) then ` + ran + ` end
	when cmd.head = '/session' and split_part(r.body, E'\n', 1) = 'Session: ' || $1 then ` + ran + `
	when cmd.head = '/compact' and starts_with(r.body, 'Compaction complete') then ` + ran + `
	end`

// The host ends the name at a colon and trims JavaScript whitespace from the argument.
const (
	modelQuery  = `m.body ~ U&'^/models?:?[` + model.JavaScriptWhitespaceSQL + `]*$'`
	effortQuery = `m.body ~ U&'^/effort:?[` + model.JavaScriptWhitespaceSQL + `]*$'`
)

// A shell report echoes the exact stored Send before a blank line. Its refusal is outside a
// fence. Use the first occurrence of the opening fence in the output as the closing candidate;
// words inside stdout cannot be mistaken for a refusal.
const legacyShellOutcome = `
	select case
		when report like 'The command was not run: _%' then ` + refused + `
		when report = 'The command printed nothing.' then ` + ran + `
		when starts_with(report, E'The command printed nothing.\n\n') then case
			when report like E'The command printed nothing.\n\nThe command could not start: _%' then ` + refused + `
			else ` + ran + ` end
		when closing > 1 and substr(output, closing - 1, 1) = E'\n' and
			(length(output) = closing + length(fence) - 1 or substr(output, closing + length(fence), 2) = E'\n\n') then ` + ran + `
		end
	from (select substr(r.body, length(m.body) + 3) as report
		where starts_with(r.body, m.body || E'\n\n')) shell
	cross join lateral (select substring(report from '^(\x60{3,})\n') as fence offset 0) f
	cross join lateral (select substr(report, length(fence) + 2) as output offset 0) o
	cross join lateral (select strpos(output, fence) as closing offset 0) c`
