package api

import (
	"net/http"
)

var _ = declareRoute(routeDecl{
	Method:      http.MethodPost,
	Pattern:     "/api/v1/deploys",
	Auth:        authAny,
	Description: "Record a program's deployed build {repo, program, commit, deployed_at?, url?, generation?, image_digest?, config_fingerprint?}; 201 carries the new deploy and its credential-resolved writer, 200 the unchanged current build, or the stored deploy of a generation named again, 400 DEPLOY_INPUT or DEPLOY_COMMIT_UNKNOWN, 409 DEPLOY_NOT_NEWEST. A deploy that names a generation (1 or more) is keyed by its program and its generation: a new generation is a new deploy whatever its commit, and one below the program's newest, or deployed before the program's current deploy, is 409. image_digest is sha256: and 64 lowercase hexadecimal characters, config_fingerprint 1 to 128 characters. A project-scoped credential cannot write a deployment-wide fact.",
	Handler:     (*server).createDeploy,
	Successor:   successorIs(http.MethodPost, "/deploys"),
	WriteClass:  scopeDeployment,
	Shape: routeShape{
		Status: http.StatusCreated, Response: deployResponse{}, Request: deployInput{},
		Also: []routeAnswer{{Status: http.StatusOK, Body: deployResponse{}}},
	},
})
