package api

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/dispatch/access"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/deliveryrank"
)

var _ = declareRow(func(s *server) routeRow {
	return routeRow{
		Method: http.MethodPost, Pattern: "/projects/{key}/delivery-rank", Auth: authAny,
		Resource: "delivery-rank", Kind: kindComputation,
		NoRequestKey: true,
		Description:  fmt.Sprintf("Read the delivery rank of up to %d entries across returned, starting and holding from one snapshot. The returned and starting arrays are required; holding and waiting default to empty arrays. A key must be valid and may appear only once in the line and once in holding. waiting names the keys of returned and starting that wait for a slot, each once; it is not counted in the bound, because it names only keys of the line. Within a band, returned keys keep their request order and precede starting keys. first is the first waiting key in that line, or null when waiting is empty. For each holder, below_first says whether first ranks above it. A private input outside the caller's scope can affect rank but appears only as hidden_inputs, not in read_set. If a bound stops the read or a requested issue is missing from the project, answer unread instead of a partial decision. A project-scoped credential may request only its own project. Writes no row and appends no event.", deliveryrank.MaxCandidates),
		Handler:      s.postDeliveryRank,
		Body:         requestBody{Kind: bodyJSON, Type: deliveryRankRequest{}},
		Shape: routeShape{Status: http.StatusOK, Response: deliveryRankDecision{},
			Also: []routeAnswer{{Status: http.StatusOK, Body: deliveryRankUnread{}}}},
		Scope: scopeProject, ProjectOf: projectPathProject,
		Refusals: []apicode.Refusal{
			undeclaredKeyRefusal, projectMissingRefusal, valuePastBoundRefusal,
			{Condition: apicode.DeliveryRankBodyInvalid, Code: apicode.InvalidBody},
		},
	}
})

type deliveryRankRequest struct {
	Returned []string `json:"returned" required:"true" nullable:"false"`
	Starting []string `json:"starting" required:"true" nullable:"false"`
	Holding  []string `json:"holding,omitempty" nullable:"false"`
	Waiting  []string `json:"waiting,omitempty" nullable:"false"`
}

type deliveryRankDecision struct {
	Project      string                     `json:"project"`
	Setting      deliveryrank.Setting       `json:"rank_order" enum:"priority_first,board_rank_alone"`
	Bands        []deliveryrank.BandEntries `json:"bands" nullable:"false"`
	First        *string                    `json:"first"`
	Holders      []deliveryrank.Holder      `json:"holders" nullable:"false"`
	ReadSet      deliveryrank.ReadSet       `json:"read_set"`
	HiddenInputs bool                       `json:"hidden_inputs"`
	ReadAt       time.Time                  `json:"read_at"`
}

type deliveryRankUnread struct {
	Project string              `json:"project"`
	Unread  deliveryrank.Unread `json:"unread"`
	ReadAt  time.Time           `json:"read_at"`
}

func (s *server) postDeliveryRank(w http.ResponseWriter, r *http.Request) {
	if !s.requireAuthenticated(w, r) {
		return
	}
	key := r.PathValue("key")
	caller, scoped := s.callerProject(r)
	// The generic project gate covers public projects. This decision is for the caller's own line.
	if scoped && caller != key {
		writeError(w, r, apicode.ProjectScope, "a project-scoped credential can request delivery rank only for its own project")
		return
	}
	request := v2Body[deliveryRankRequest](r)
	for _, optional := range []struct {
		name string
		list *[]string
	}{{"holding", &request.Holding}, {"waiting", &request.Waiting}} {
		if *optional.list != nil {
			continue
		}
		decoded, _ := decodedV2(r)
		for name := range decoded.members {
			if strings.EqualFold(name, optional.name) {
				s.writeHandlerError(w, r, errorf(apicode.InvalidBody, "%s must be an array when present", optional.name))
				return
			}
		}
		*optional.list = []string{}
	}
	if err := request.validate(); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	pool, err := s.readyPool()
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	ctx := r.Context()
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	defer tx.Rollback(ctx)

	var readAt time.Time
	if err := tx.QueryRow(ctx, `select now() from projects where key = $1`, key).Scan(&readAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			err = errorf(apicode.ProjectNotFound, "project not found")
		}
		s.writeHandlerError(w, r, err)
		return
	}
	credential := access.Credential{Listed: []string{caller}}
	loaded, err := deliveryrank.Load(ctx, tx, key, request.Returned, request.Starting, request.Holding, func(project string, private bool) bool {
		return !scoped || access.CredentialCovers(credential, project, private)
	})
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if err := tx.Commit(ctx); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	answer := deliveryrank.BuildAnswer(key, request.Returned, request.Starting, request.Holding, request.Waiting, loaded)
	if answer.Unread != nil {
		WriteJSON(w, http.StatusOK, deliveryRankUnread{Project: answer.Project, Unread: *answer.Unread, ReadAt: readAt.UTC()})
		return
	}
	decision := deliveryRankDecision{
		Project: answer.Project, Setting: answer.Setting, Bands: answer.Bands, Holders: answer.Holders,
		ReadSet: answer.ReadSet, HiddenInputs: answer.HiddenInputs, ReadAt: readAt.UTC(),
	}
	if answer.First != "" {
		decision.First = &answer.First
	}
	WriteJSON(w, http.StatusOK, decision)
}

func (request deliveryRankRequest) validate() error {
	if request.Returned == nil || request.Starting == nil {
		return errorf(apicode.InvalidBody, "returned and starting must both be arrays")
	}
	// waiting is no part of the bound: it names only keys of returned and starting, each once.
	count := len(request.Returned) + len(request.Starting) + len(request.Holding)
	if count > deliveryrank.MaxCandidates {
		return countExceededError(apicode.CapExceeded, "returned, starting and holding combined", count, deliveryrank.MaxCandidates)
	}
	// A key can appear both in the line and in holding. line maps each key of the line to whether
	// waiting has not named it yet.
	line := make(map[string]bool, len(request.Returned)+len(request.Starting))
	held := make(map[string]bool, len(request.Holding))
	for i, part := range [][]string{request.Returned, request.Starting, request.Holding} {
		seen := line
		if i == 2 {
			seen = held
		}
		for _, key := range part {
			if !issueKeyPattern.MatchString(key) {
				return errorf(apicode.InvalidBody, "%q is not an issue key", key)
			}
			if _, twice := seen[key]; twice {
				return errorf(apicode.InvalidBody, "an issue key occurs more than once in the line or in holding")
			}
			seen[key] = true
		}
	}
	for _, key := range request.Waiting {
		unnamed, inLine := line[key]
		if !inLine {
			return errorf(apicode.InvalidBody, "a waiting key must be a key of returned or starting")
		}
		if !unnamed {
			return errorf(apicode.InvalidBody, "an issue key occurs more than once in waiting")
		}
		line[key] = false
	}
	return nil
}
