package api

import (
	"fmt"
	"net/http"
	"strings"
	"unicode"

	"github.com/jackc/pgx/v5"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/deliveryrank"
	"github.com/sjawhar/envoy/internal/dispatch/itemblocks"
	"github.com/sjawhar/envoy/internal/dispatch/model"
)

// projectListQuery counts every project's open asks in one grouped read, in place of a subquery
// per project row (projectOpenAsksJoin). It is named here rather than written inside the handler
// so the plan test explains the statement the route runs.
//
// The count reads the ask's row's state, not its node's: the one writer of an answer state writes
// the two in one transaction (asks.Settle), so they differ only inside a roll's window, between a
// process of the release before writing an answer state to the row alone and the decisions step's
// catch-up tick that states it on the node; R3 holds the reads that show an answer to the node,
// and a count shows none.
const projectListQuery = `
		select p.key, p.name, coalesce(open_asks.total, 0), p.gated_steps, p.default_repo, p.proven_sessions,
			p.created_at, ` + deliveryrank.SettingColumn + ` as rank_order
		from projects p` + deliveryrank.SettingJoin + projectOpenAsksJoin + `
		order by p.key
	`

// projectOpenAsksJoin joins each project row `p` to its open asks' count, open_asks.total, in one
// grouped read: an ask belongs to the project of its issue, else of its document, as the inbox
// reads it, and a project with no open ask has no row of that count, which a coalesce reads as 0.
// GET /api/v1/projects and the /api/v2 reads of projects (projectV2Query) read the count through
// it alike.
const projectOpenAsksJoin = `
		left join (
			select coalesce(i.project_key, ar.project_key) as project_key, count(*) as total
			from asks a
			left join issues i on i.key = a.issue_key
			left join artifacts ar on ar.id = a.artifact_id
			where a.state = 'open'
			  and (i.key is null or i.closed_at is null)
			group by coalesce(i.project_key, ar.project_key)
		) open_asks on open_asks.project_key = p.key`

// projectRowQuery reads one project as GET /api/v1/projects lists it (projectListQuery), so the
// answer of the proven-sessions routes carries the open-ask count the list shows, not a zero.
const projectRowQuery = `select * from (` + projectListQuery + `) listed where listed.key = $1`

// scanListedProject reads one row of projectListQuery or projectRowQuery. A stored list of gated
// steps may hold the retired `decisions` step until the decisions step rewrites it, and the
// database's check still admits it: the project is answered without it, by the list and by the
// route that answers one row alike.
func scanListedProject(row pgx.Row) (model.Project, error) {
	var project model.Project
	if err := row.Scan(&project.Key, &project.Name, &project.OpenAsks, &project.GatedSteps,
		&project.DefaultRepo, &project.ProvenSessions, &project.CreatedAt, &project.RankOrder); err != nil {
		return model.Project{}, err
	}
	// kept for one release: check-narrowings
	project.GatedSteps = gatedStepsWithout(project.GatedSteps)
	return project, nil
}

func (s *server) listProjects(w http.ResponseWriter, r *http.Request) {
	if !s.requireAuthenticated(w, r) {
		return
	}
	rows, err := s.deps.Store.Pool.Query(r.Context(), projectListQuery)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	defer rows.Close()
	projects := []model.Project{}
	for rows.Next() {
		project, err := scanListedProject(rows)
		if err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		projects = append(projects, project)
	}
	if err := rows.Err(); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	WriteJSON(w, http.StatusOK, projects)
}

// createProjectInput is the body of POST /api/v1/projects and of POST /api/v2/projects.
// DefaultAssignee is optional in the body and never optional in the row: a call that names none
// takes the person creating the project, and only a caller acting for nobody has to name one
// (createProjectFrom below).
type createProjectInput struct {
	Key             string       `json:"key" required:"true"`
	Name            string       `json:"name" required:"true"`
	DefaultAssignee string       `json:"default_assignee"`
	Actor           *model.Actor `json:"actor"`
}

// createdProject is the answer of POST /api/v1/projects: the project as created, and the default
// assignee the create stored, so the caller knows whom the project's unowned work lands on without
// a second read. /api/v1's project list leaves the default out: GET
// /api/v1/settings/project-default-assignees, which needs the person scope, is its one read of
// every project's default, so a credential that route refuses reads no default off the list
// either; GET /api/v2/projects adds it only under include=default_assignee, which needs the same
// scope. POST /api/v2/projects answers the same values in the shape GET /api/v2/projects lists a
// project in (createProjectV2). The project.created event carries the project alone.
type createdProject struct {
	model.Project
	DefaultAssignee string `json:"default_assignee"`
}

func (s *server) createProject(w http.ResponseWriter, r *http.Request) {
	var input createProjectInput
	if err := decodeJSON(r, &input); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if created, ok := s.createProjectFrom(w, r, input); ok {
		WriteJSON(w, http.StatusCreated, created)
	}
}

// createProjectFrom creates the project input names, the work POST /api/v1/projects and POST
// /api/v2/projects both do once each has read its body. It returns the project as created and
// true, and each route writes its own answer of it; where the create fails it has written the
// refusal and returns false.
func (s *server) createProjectFrom(w http.ResponseWriter, r *http.Request, input createProjectInput) (createdProject, bool) {
	actor, ok := s.requireActor(w, r, input.Actor)
	if !ok {
		return createdProject{}, false
	}
	input.Key = strings.TrimSpace(input.Key)
	input.Name = strings.TrimSpace(input.Name)
	if !projectKeyPattern.MatchString(input.Key) {
		writeError(w, r, apicode.InvalidProject, projectKeyProblem("key", input.Key))
		return createdProject{}, false
	}
	if input.Name == "" {
		writeError(w, r, apicode.InvalidProject, "project name is required")
		return createdProject{}, false
	}
	// Any bearer writes a name into the project list every dashboard reads, and no route renames a
	// project, so a name is capped as an issue title is and shows a reader what it says.
	if length := itemblocks.Units16(input.Name); length > contracts.ProjectNameMax {
		capExceeded(w, r, "name", length, contracts.ProjectNameMax)
		return createdProject{}, false
	}
	if problem := projectNameProblem(input.Name); problem != "" {
		writeError(w, r, apicode.InvalidProject, problem)
		return createdProject{}, false
	}
	// Every project names a person. The column refuses nothing
	// (store/migrations/20261111210103_projects_default_assignee_not_null.up.sql) because the
	// chain that decides who an issue's question reaches ends here, so the default is resolved
	// in two steps: the login the call names, then the person the creating credential acts for,
	// which is actorPerson (issue_assignee.go), the step defaultAssignee opens with, read off
	// the same actor.
	//
	// actingPerson is deliberately not called for it: it refuses a caller holding no `person`
	// scope (server.go), and this route is scopeDeployment (its route file) — the deployment's
	// own token creates projects, and that token holds no scope at all. Such a caller acts for
	// nobody, so it must name the person itself, which is the refusal below. Whichever step
	// answers, the login is held to somebody who has signed in (allowedLogin), as PUT
	// /api/v1/projects/{key}/default-assignee holds one: a typo never becomes a stored default,
	// and neither does the owner a broker-issued token names, which the broker decides rather
	// than the people table.
	projectDefault := strings.TrimSpace(input.DefaultAssignee)
	if projectDefault == "" {
		if login, acts := actorPerson(actor); acts {
			projectDefault = login
		}
	}
	if projectDefault == "" {
		writeError(w, r, apicode.InvalidProject,
			"default_assignee is required: this credential acts for no person, so the call must name "+
				"the person a project's unowned work lands on")
		return createdProject{}, false
	}
	projectDefault, err := s.allowedLogin(r.Context(), projectDefault)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return createdProject{}, false
	}
	tx, err := s.begin(r.Context())
	if err != nil {
		s.writeHandlerError(w, r, err)
		return createdProject{}, false
	}
	defer tx.Rollback(r.Context())
	var created createdProject
	if err := tx.QueryRow(r.Context(), `
		insert into projects (key, name, default_assignee) values ($1, $2, $3)
		returning key, name, gated_steps, default_repo, proven_sessions, default_assignee, created_at
	`, input.Key, input.Name, projectDefault).Scan(
		&created.Key, &created.Name, &created.GatedSteps, &created.DefaultRepo, &created.ProvenSessions,
		&created.DefaultAssignee, &created.CreatedAt); err != nil {
		if isUniqueViolation(err) {
			writeError(w, r, apicode.ProjectExists, "a project with this key already exists")
			return createdProject{}, false
		}
		s.writeHandlerError(w, r, err)
		return createdProject{}, false
	}
	// The project's row of project_rank_orders is inserted in the create's transaction, so a create
	// whose row fails leaves no project and no event. The answer and project.created read the
	// setting off the row the insert returns, through the one expression of it
	// (deliveryrank.SettingColumn), not through a join: a statement's other parts read its one
	// snapshot, which does not hold a row the statement inserts. The table has no foreign key, so a
	// row stored by hand for a key no project held refuses the create.
	if err := tx.QueryRow(r.Context(), `
		insert into `+deliveryrank.SettingTable+` (project_key) values ($1)
		returning `+deliveryrank.SettingColumn, created.Key).Scan(&created.RankOrder); err != nil {
		if isUniqueViolation(err) {
			writeError(w, r, apicode.ProjectExists, "a delivery-rank setting is already stored for this key, which no project held")
			return createdProject{}, false
		}
		s.writeHandlerError(w, r, err)
		return createdProject{}, false
	}
	event, err := s.appendEvent(r.Context(), tx, projectOwner(created.Key).event("project.created", actor, created.Project))
	if err != nil {
		s.writeHandlerError(w, r, err)
		return createdProject{}, false
	}
	if err := tx.Commit(r.Context()); err != nil {
		s.writeHandlerError(w, r, err)
		return createdProject{}, false
	}
	s.publish(r.Context(), event)
	return created, true
}

// projectNameProblem refuses a project name that would mislead its reader: one holding a control
// character, one holding a bidi embedding, override or isolate (U+202A-U+202E, U+2066-U+2069), the
// controls a Trojan Source spoof reorders text with, and one with no visible character: no letter,
// number, punctuation or symbol other than the blank fillers U+115F, U+1160, U+3164, U+FFA0 and
// U+2800, and no code point Go's Unicode tables leave unassigned other than a noncharacter or a
// reserved default-ignorable (visibleCharacter). Every other format character and combining mark
// does visible work in real names and stays beside a visible one: the joiner inside an emoji, a
// flag's tag characters, a direction mark (U+200E, U+200F, U+061C) in mixed-direction text, a soft
// hyphen, an accent written as a combining mark. It answers "" for a name it takes.
func projectNameProblem(name string) string {
	visible := false
	for _, character := range name {
		switch {
		case unicode.Is(unicode.Cc, character):
			return fmt.Sprintf("name holds U+%04X, a control character", character)
		case (character >= 0x202A && character <= 0x202E) || (character >= 0x2066 && character <= 0x2069):
			return fmt.Sprintf("name holds U+%04X, a bidi control that reorders the text a reader sees", character)
		case visibleCharacter(character):
			visible = true
		}
	}
	if !visible {
		return "name has no visible character"
	}
	return ""
}

// blankGlyphs are characters Unicode files as letters or symbols that render as blank space: the
// Hangul fillers (U+115F, U+1160, U+3164, U+FFA0, category Lo) and the Braille pattern blank
// (U+2800, So). A name of only these looks empty wherever it is shown.
var blankGlyphs = map[rune]bool{0x115F: true, 0x1160: true, 0x3164: true, 0xFFA0: true, 0x2800: true}

// visibleCharacter reports whether the character is one a reader sees: a letter, number,
// punctuation or symbol (Unicode L, N, P, S) other than the blank fillers, or a code point Go's
// Unicode tables leave unassigned (Cn), since a Unicode release newer than those tables may have
// made it a character the reader's device draws. Two kinds of unassigned code point are not
// visible: a noncharacter (U+FDD0-U+FDEF and each code point ending in FFFE or FFFF), which
// Unicode's stability policy guarantees is never assigned, and a reserved default-ignorable
// (U+2065, U+FFF0-U+FFF8, U+E0000-U+E0FFF), the ranges Unicode sets aside for characters that
// render as nothing; that reservation is Unicode's allocation practice, not a
// stability guarantee. The two property tables hold exactly those unassigned code points. A code
// point a future Unicode assigns outside them as whitespace or a format character counts as visible
// here until Go's tables learn it. Combining marks, format characters, private-use characters (Co)
// and whitespace are not visible. A surrogate (Cs) never reaches here: ranging over a Go string
// yields U+FFFD for invalid UTF-8, which an encoded surrogate is, and JSON decoding writes a lone
// surrogate escape as U+FFFD too.
func visibleCharacter(character rune) bool {
	switch {
	case unicode.In(character, unicode.L, unicode.N, unicode.P, unicode.S):
		return !blankGlyphs[character]
	case unicode.Is(unicode.Cn, character):
		return !unicode.In(character, unicode.Noncharacter_Code_Point, unicode.Other_Default_Ignorable_Code_Point)
	}
	return false
}
