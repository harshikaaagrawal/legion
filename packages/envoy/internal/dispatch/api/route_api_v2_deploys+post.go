package api

import (
	"net/http"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/model"
)

var _ = declareRow(func(s *server) routeRow {
	return routeRow{
		Method: http.MethodPost, Pattern: "/deploys", Auth: authAny, Versions: onlyV2,
		Description: "Record a program's deployed build: repo is the " +
			"owner/repo the program is built from, program 1 to 64 lowercase letters, digits or hyphens, commit the " +
			"40 lowercase hexadecimal characters of the build, and deployed_at no more than five minutes ahead (the " +
			"time of the request where the body names none). generation, image_digest and config_fingerprint are " +
			"optional: generation an integer of 1 or more, image_digest sha256: and 64 lowercase hexadecimal " +
			"characters, config_fingerprint 1 to 128 characters. A deploy that names a generation is keyed by its " +
			"program and its generation: a new generation is a new deploy whatever its commit, so a roll of one build " +
			"with a new config opens a new observation window, and the same generation again answers 200 the stored " +
			"deploy. Answers 201 the new deploy, its writer the credential's own identity, and 200 the program's " +
			"current deploy where a body with no generation names that build again. 400 " +
			"DEPLOY_INPUT for a value the record does not take, 400 DEPLOY_COMMIT_UNKNOWN where GitHub proves the " +
			"repository holds no such commit, and 409 DEPLOY_NOT_NEWEST for a deploy older than the program's " +
			"current one, a new generation among them, or a generation below the program's newest. A deploy is a " +
			"deployment-wide fact, so a credential scoped to one project is refused it.",
		Handler:  s.createDeployV2,
		Resource: "deploys", Kind: kindCollection,
		Body: requestBody{Kind: bodyJSON, Type: deployInput{}},
		Shape: routeShape{
			Status: http.StatusCreated, Response: model.Deploy{},
			Also: []routeAnswer{{Status: http.StatusOK, Body: model.Deploy{}}},
		},
		Scope: scopeDeployment,
		Refusals: []apicode.Refusal{
			undeclaredKeyRefusal,
			{Condition: apicode.DeployInputInvalid, Code: apicode.DeployInput},
			{Condition: apicode.DeployCommitAbsent, Code: apicode.DeployCommitUnknown},
			{Condition: apicode.DeployOlderThanCurrent, Code: apicode.DeployNotNewest},
		},
	}
})
