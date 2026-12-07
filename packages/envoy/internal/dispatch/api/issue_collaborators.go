package api

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/legion"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/legionclaim"
)

// collaboratorReason is one way a person or an agent worked an issue. The values are bits so a
// row's set is one word; collaboratorReasons lists them in the order every answer spells them.
type collaboratorReason uint8

const (
	reasonAssignee collaboratorReason = 1 << iota
	reasonClaimed
	reasonPosted
	reasonAnswered
)

var collaboratorReasons = []struct {
	reason collaboratorReason
	name   string
}{
	{reasonAssignee, "assignee"},
	{reasonClaimed, "claimed"},
	{reasonPosted, "posted"},
	{reasonAnswered, "answered"},
}

// collaboratorEventReasons is every event type whose actor worked the issue, with what it did:
// claimed it, wrote on it or one of its documents (a comment, a message, an ask, a document
// version, an agent's reply to a comment or message delivery), or answered one of its asks. An
// issue document's events carry the issue's key (ownerForArtifact), so one read by issue_key
// covers them.
var collaboratorEventReasons = map[string]collaboratorReason{
	"issue.claimed":    reasonClaimed,
	"comment.created":  reasonPosted,
	"message.created":  reasonPosted,
	"ask.opened":       reasonPosted,
	"artifact.version": reasonPosted,
	"comment.answered": reasonPosted,
	"message.answered": reasonPosted,
	"ask.answered":     reasonAnswered,
}

// collaboratorEventTypes is collaboratorEventReasons' keys, the type list the one events read
// binds beside issue.role_holders_changed.
var collaboratorEventTypes = slices.Sorted(maps.Keys(collaboratorEventReasons))

// legionRegistryOK is the one state of legion_registry this build answers (issueCollaborators).
const legionRegistryOK = "ok"

// issueCollaborators is GET /api/v1/issues/{key}/collaborators, and the read GET
// /api/v2/issues/{key}/collaborators pages into its own answer (issueCollaboratorsOf,
// listIssueCollaboratorsV2).
type issueCollaborators struct {
	IssueKey string               `json:"issue_key"`
	People   []collaboratorPerson `json:"people"`
	Agents   []collaboratorAgent  `json:"agents"`
	// LegionRegistry is "ok" whenever the read succeeds: the issue's Legion agents come from
	// Dispatch's own records of its role holders, and the view asks no listener. The enum keeps
	// "unavailable": while a release rolls, a reader can still be answered by the build before
	// this one, which says "unavailable" when its listener does not answer, and then lists only
	// the sessions the issue's events name, so a reader keeps reading the value.
	LegionRegistry string `json:"legion_registry" enum:"ok,unavailable"`
}

// collaboratorPerson is one person, by canonical login.
type collaboratorPerson struct {
	Kind    string   `json:"kind" enum:"user"`
	Login   string   `json:"login"`
	Reasons []string `json:"reasons" enum:"assignee,claimed,posted,answered"`
	// LastAt is the newest event that made them a collaborator; null for an assignee who did
	// nothing else on the issue.
	LastAt *string `json:"last_at"`
}

// collaboratorAgent is one agent session, by id. It carries no running state: a reader takes
// that from the agent list (GET /api/v1/agents), so one agent never shows two states on one page.
type collaboratorAgent struct {
	Kind      string `json:"kind" enum:"session"`
	SessionID string `json:"session_id"`
	// Title is the newest title the session stamped on anything it wrote, which a later write
	// carrying none does not take away; null for a session that never stamped one.
	Title   *string  `json:"title"`
	Reasons []string `json:"reasons" enum:"assignee,claimed,posted,answered"`
	// LastAt is the newest event that made the session a collaborator; null for a session that
	// holds or held a role of the issue and wrote no such event on it.
	LastAt *string `json:"last_at"`
	// Legion is the role of the issue the session holds or held (collaboratorLegion); null for a
	// session the issue's role holders never named.
	Legion *collaboratorLegion `json:"legion"`
}

// collaboratorLegion is one pair of the issue's role holders, a role and a session that holds or
// held it: the role, its token (legionRoleTokenOf), one for every session of the role whatever
// claim the session holds it by, and StartedAt, the first time Dispatch recorded the pair.
// ReplacedBy and ReplacedAt name the session that took the role after it and the first time that
// session took the role after this one's last hold, null for a session that holds the role now
// and for the role's last session.
type collaboratorLegion struct {
	Role       string  `json:"role"`
	RoleToken  string  `json:"role_token"`
	StartedAt  string  `json:"started_at"`
	ReplacedBy *string `json:"replaced_by"`
	ReplacedAt *string `json:"replaced_at"`
}

// collaboratorLegionAgent is one Legion entry of the view: a session, the times of its pair and
// whether the stored set names it (collaboratorRoleHolderRecord), and the role of the issue the
// session holds or held (roleHolderAgentsOf).
type collaboratorLegionAgent struct {
	sessionID string
	collaboratorRoleHolderRecord
	legion collaboratorLegion
}

// collaboratorTally is what the events say about one person or session.
type collaboratorTally struct {
	reasons collaboratorReason
	lastAt  *time.Time
}

func (t *collaboratorTally) add(reason collaboratorReason, at *time.Time) {
	t.reasons |= reason
	if at != nil && (t.lastAt == nil || at.After(*t.lastAt)) {
		t.lastAt = at
	}
}

func (t *collaboratorTally) reasonNames() []string {
	names := []string{}
	for _, known := range collaboratorReasons {
		if t.reasons&known.reason != 0 {
			names = append(names, known.name)
		}
	}
	return names
}

func tallyOf(tallies map[string]*collaboratorTally, id string) *collaboratorTally {
	tally, ok := tallies[id]
	if !ok {
		tally = &collaboratorTally{}
		tallies[id] = tally
	}
	return tally
}

// getIssueCollaborators answers everyone who worked an issue: the assignee, and every actor of
// the issue's claim, writing and answer events, people by login and sessions by id, merged with
// every session that holds or held a role of the issue (roleHolderAgentsOf). It asks no listener.
// The cost is fixed: the assignee, one events read by issue_key and type (the (issue_key, seq)
// index), the role-holder read and one title read.
func (s *server) getIssueCollaborators(w http.ResponseWriter, r *http.Request) {
	if !s.requireAuthenticated(w, r) {
		return
	}
	collaborators, err := s.issueCollaboratorsOf(r.Context(), r.PathValue("key"))
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	WriteJSON(w, http.StatusOK, collaborators)
}

// issueCollaboratorsOf is everyone who worked the issue key, as both versions of GET
// collaborators read them: the people, newest first, and the agent sessions, those that hold or
// held a role of the issue first. A key no issue carries is pgx.ErrNoRows.
//
// The issue's Legion agents are Dispatch's own records: the stored set of its role holders by
// session (readIssueRoleHolderSet), which names every session that holds a role, two sessions of
// one role among them, and the sets its issue.role_holders_changed events name
// (tallyCollaboratorEvents). Those events carry the fold, one session per role
// (issueRoleHoldersChange), so a session that has left the stored set is in the view only where a
// write made it its role's fold holder (foldWins: the holder whose claim works the role's step,
// else the newest). The assignee, the events read and the role-holder read run in one read-only,
// repeatable-read transaction, so the events and the stored set answer one moment: a publication
// that commits between the two reads is in neither. The titles are read after it.
func (s *server) issueCollaboratorsOf(ctx context.Context, key string) (issueCollaborators, error) {
	tx, err := s.deps.Store.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return issueCollaborators{}, err
	}
	defer tx.Rollback(ctx)
	var assignee *string
	if err := tx.QueryRow(ctx, `select assignee from issues where key = $1`, key).Scan(&assignee); err != nil {
		return issueCollaborators{}, err
	}
	people := map[string]*collaboratorTally{}
	sessions := map[string]*collaboratorTally{}
	held := collaboratorRoleHolders{}
	if assignee != nil {
		if login := model.CanonicalLogin(*assignee); login != "" {
			tallyOf(people, login).add(reasonAssignee, nil)
		}
	}
	if err := tallyCollaboratorEvents(ctx, tx, key, people, sessions, held); err != nil {
		return issueCollaborators{}, err
	}
	stored, _, err := readIssueRoleHolderSet(ctx, tx, key)
	if err != nil {
		return issueCollaborators{}, fmt.Errorf("read issue role holders by session: %w", err)
	}
	held.addStored(stored.Holders...)
	if err := tx.Commit(ctx); err != nil {
		return issueCollaborators{}, err
	}
	agents, err := s.collaboratorAgents(ctx, sessions, roleHolderAgentsOf(key, held))
	if err != nil {
		return issueCollaborators{}, err
	}
	return issueCollaborators{
		IssueKey:       key,
		People:         collaboratorPeople(people),
		Agents:         agents,
		LegionRegistry: legionRegistryOK,
	}, nil
}

// tallyCollaboratorEvents is the view's one events read. It reads the issue's claim, writing and
// answer events, one row per actor and type, into people (by canonical login) and sessions (by
// id). A session acting for a person's token is an agent; the daemon's lifecycle writer and system
// writers are nobody. The same statement reads the payload (issueRoleHoldersChange) of each of the
// issue's issue.role_holders_changed events, whose actor is the daemon and so nobody, into held:
// every pair the set an event stored or the set it replaced names.
func tallyCollaboratorEvents(
	ctx context.Context, q queryer, key string, people, sessions map[string]*collaboratorTally, held collaboratorRoleHolders,
) error {
	rows, err := q.Query(ctx, `
		select coalesce(actor->>'kind', ''), coalesce(actor->>'id', ''), type, max(created_at),
			jsonb_agg(payload) filter (where type = 'issue.role_holders_changed')
		from events
		where issue_key = $1 and (type = any($2) or type = 'issue.role_holders_changed')
		group by 1, 2, 3
	`, key, collaboratorEventTypes)
	if err != nil {
		return fmt.Errorf("query issue collaborators: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var kind, id, eventType string
		var at time.Time
		var changes []issueRoleHoldersChange
		if err := rows.Scan(&kind, &id, &eventType, &at, &changes); err != nil {
			return fmt.Errorf("scan issue collaborator: %w", err)
		}
		reason, collaborator := collaboratorEventReasons[eventType]
		if !collaborator {
			for _, change := range changes {
				held.add(change.Holders...)
				held.add(change.PreviousHolders...)
			}
			continue
		}
		switch kind {
		case "user":
			if login := model.CanonicalLogin(id); login != "" {
				tallyOf(people, login).add(reason, &at)
			}
		case "session":
			// The Legion daemon's session holds no conversation and no title, so it is never a
			// collaborator.
			if id != "" && !legion.DaemonSession(id) {
				tallyOf(sessions, id).add(reason, &at)
			}
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate issue collaborators: %w", err)
	}
	return nil
}

// collaboratorRoleHolderRecord is the times of one (role, session) pair of an issue's role
// holders: every distinct time Dispatch recorded the pair, ascending, since a pair that leaves the
// set and comes back is recorded again, and whether the issue's stored set names it.
type collaboratorRoleHolderRecord struct {
	times   []time.Time
	current bool
}

// first is the first time Dispatch recorded the pair, when the session first took the role.
func (record collaboratorRoleHolderRecord) first() time.Time {
	return record.times[0]
}

// newest is the newest time Dispatch recorded the pair, when the session last took the role.
func (record collaboratorRoleHolderRecord) newest() time.Time {
	return record.times[len(record.times)-1]
}

// takenAfter is the earliest time Dispatch recorded the pair after at, or the pair's newest time
// where none is after at.
func (record collaboratorRoleHolderRecord) takenAfter(at time.Time) time.Time {
	index, found := slices.BinarySearchFunc(record.times, at, time.Time.Compare)
	if found {
		index++
	}
	if index == len(record.times) {
		return record.newest()
	}
	return record.times[index]
}

// collaboratorRoleHolders is every pair (role, session) the role holders of an issue name, in its
// stored set by session or in either set of one of its issue.role_holders_changed events, with
// every distinct time Dispatch recorded the pair and whether the stored set names it.
type collaboratorRoleHolders map[issueRoleHolder]collaboratorRoleHolderRecord

// add records each of pairs an event names (keep).
func (held collaboratorRoleHolders) add(pairs ...issueRoleHolderRecord) {
	for _, pair := range pairs {
		held.keep(issueRoleHolder{Role: pair.Role, Session: pair.Session}, pair.RecordedAt, false)
	}
}

// addStored records each session of the issue's stored set by session (keep), two sessions of one
// role among them, and marks its pair current.
func (held collaboratorRoleHolders) addStored(holders ...issueRoleHolderSetRecord) {
	for _, holder := range holders {
		held.keep(issueRoleHolder{Role: holder.Role, Session: holder.Session}, holder.RecordedAt, true)
	}
}

// keep records at among the times already recorded for pair, once and in ascending order, and
// marks pair current when current is true. A pair that stays in the set is named at its one time
// by every set that holds it, so each time is kept once.
func (held collaboratorRoleHolders) keep(pair issueRoleHolder, at time.Time, current bool) {
	record := held[pair]
	if index, found := slices.BinarySearchFunc(record.times, at, time.Time.Compare); !found {
		record.times = slices.Insert(record.times, index, at)
	}
	record.current = record.current || current
	held[pair] = record
}

// roleHolderAgentsOf is the Legion entries of the issue key, one for each pair of held, whose
// StartedAt is the pair's first recorded time. The entries are ordered by role, Legion's six in the
// order of legionclaim.Roles and then every other role by name (legionclaim.CompareRoles), then by
// role token, which is one for each role of one issue (legionRoleTokenOf) and so names every
// session of the role, whatever claim the session holds it by, then newest first. Within a role
// the sessions the stored set names are current and stand last, whatever the times, since two
// writes of one issue that overlap can record the pair they replace later than the pair they
// store; two sessions can hold one role (readIssueRoleHolderSet). The other sessions stand before
// them. Each group is in the order each last took the role: by the pair's newest recorded time,
// then by session id. Each entry's ReplacedBy names the session that comes after it in that
// order, and its ReplacedAt the first time that session took the role after this one's last hold:
// the earliest recorded time of the next pair after this pair's newest, or the next pair's newest
// where none is after it. Both are null for a current session, which still holds the role, and
// for the role's last session.
func roleHolderAgentsOf(key string, held collaboratorRoleHolders) []collaboratorLegionAgent {
	type roleHolder struct {
		session string
		collaboratorRoleHolderRecord
	}
	byRole := map[string][]roleHolder{}
	for pair, record := range held {
		byRole[pair.Role] = append(byRole[pair.Role], roleHolder{session: pair.Session, collaboratorRoleHolderRecord: record})
	}
	roles := slices.SortedFunc(maps.Keys(byRole), legionclaim.CompareRoles)
	agents := make([]collaboratorLegionAgent, 0, len(held))
	for _, role := range roles {
		holders := byRole[role]
		slices.SortFunc(holders, func(left, right roleHolder) int {
			return cmp.Or(
				boolOrder(left.current, right.current),
				left.newest().Compare(right.newest()),
				strings.Compare(left.session, right.session),
			)
		})
		token := legionRoleTokenOf(key, role)
		for index := len(holders) - 1; index >= 0; index-- {
			holder := &holders[index]
			agent := collaboratorLegionAgent{
				sessionID:                    holder.session,
				collaboratorRoleHolderRecord: holder.collaboratorRoleHolderRecord,
				legion: collaboratorLegion{
					Role:      role,
					RoleToken: token,
					StartedAt: timestampValue(holder.first()),
				},
			}
			if index+1 < len(holders) && !holder.current {
				next := &holders[index+1]
				replacedAt := timestampValue(next.takenAfter(holder.newest()))
				agent.legion.ReplacedBy, agent.legion.ReplacedAt = &next.session, &replacedAt
			}
			agents = append(agents, agent)
		}
	}
	return agents
}

// collaboratorAgents merges the event-derived sessions with the issue's Legion entries by session
// id: the Legion entries' sessions first, in the order of their chosen entries
// (roleHolderAgentsOf), then the other sessions newest first. A session that appears in more than
// one role carries the entry of the role the stored set names for it, or, where the stored set
// names it for none, the pair it took last (newest recorded time, ties to the entry that comes
// first in roleHolderAgentsOf), standing where that chosen entry stands. Each agent's title is the
// newest title the session stamped on anything it wrote (delivery.ResolveSessionTitles), which a
// later write carrying none does not take away; null for a session that never stamped one.
func (s *server) collaboratorAgents(
	ctx context.Context, sessions map[string]*collaboratorTally, roleHolderAgents []collaboratorLegionAgent,
) ([]collaboratorAgent, error) {
	chosen := make(map[string]int, len(roleHolderAgents))
	for index, entry := range roleHolderAgents {
		prev, seen := chosen[entry.sessionID]
		if !seen {
			chosen[entry.sessionID] = index
			continue
		}
		incumbent := roleHolderAgents[prev]
		if !incumbent.current && (entry.current || entry.newest().After(incumbent.newest())) {
			chosen[entry.sessionID] = index
		}
	}
	agents := make([]collaboratorAgent, 0, len(sessions)+len(chosen))
	for index, entry := range roleHolderAgents {
		if chosen[entry.sessionID] != index {
			continue
		}
		agent := newCollaboratorAgent(entry.sessionID, sessions[entry.sessionID])
		agent.Legion = &roleHolderAgents[index].legion
		agents = append(agents, agent)
	}
	others := make([]string, 0, len(sessions))
	for id := range sessions {
		if _, seen := chosen[id]; !seen {
			others = append(others, id)
		}
	}
	slices.SortFunc(others, func(left, right string) int {
		return cmp.Or(sessions[right].lastAt.Compare(*sessions[left].lastAt), strings.Compare(left, right))
	})
	for _, id := range others {
		agents = append(agents, newCollaboratorAgent(id, sessions[id]))
	}
	ids := make([]string, len(agents))
	for index, agent := range agents {
		ids[index] = agent.SessionID
	}
	titles, err := delivery.ResolveSessionTitles(ctx, s.deps.Store.Pool, ids)
	if err != nil {
		return nil, fmt.Errorf("resolve collaborator titles: %w", err)
	}
	for index := range agents {
		if title, ok := titles[agents[index].SessionID]; ok {
			agents[index].Title = &title
		}
	}
	return agents, nil
}

func newCollaboratorAgent(id string, tally *collaboratorTally) collaboratorAgent {
	if tally == nil {
		tally = &collaboratorTally{}
	}
	return collaboratorAgent{
		Kind:      "session",
		SessionID: id,
		Reasons:   tally.reasonNames(),
		LastAt:    timestampPtr(tally.lastAt),
	}
}

// collaboratorPeople is one row per login, newest last_at first, an assignee who did nothing else
// last, ties by login.
func collaboratorPeople(people map[string]*collaboratorTally) []collaboratorPerson {
	logins := slices.SortedFunc(maps.Keys(people), func(left, right string) int {
		leftAt, rightAt := people[left].lastAt, people[right].lastAt
		switch {
		case leftAt == nil && rightAt != nil:
			return 1
		case leftAt != nil && rightAt == nil:
			return -1
		case leftAt != nil && rightAt != nil:
			if order := rightAt.Compare(*leftAt); order != 0 {
				return order
			}
		}
		return strings.Compare(left, right)
	})
	rows := make([]collaboratorPerson, 0, len(logins))
	for _, login := range logins {
		rows = append(rows, collaboratorPerson{
			Kind:    "user",
			Login:   login,
			Reasons: people[login].reasonNames(),
			LastAt:  timestampPtr(people[login].lastAt),
		})
	}
	return rows
}
