package api

import (
	"net/http"

	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
)

var _ = declareRoute(routeDecl{
	Method:      http.MethodGet,
	Pattern:     "/api/v1/artifacts/{id}/reviews",
	Auth:        authAny,
	Description: "List a document's approval reviews. Each holds carries_version, the version of the person's approval that Dispatch carried to it (the version the person approved, however many carries stand between), null on every review that is no carry, whatever its reason says.",
	Handler:     (*server).listArtifactReviews,
	Successor:   successorIs(http.MethodGet, "/artifacts/{id}/reviews"),
	ID:          &idRoute{Kind: "artifact", NotFound: apicode.ArtifactNotFound},
	Read:        readEntry{Writes: readWritesNothing, AsOf: asOfNoHistory},
	Shape:       routeShape{Status: http.StatusOK, Response: []artifactReviewRead{}},
})
