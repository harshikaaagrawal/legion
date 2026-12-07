package api

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/swaggest/openapi-go/openapi31"
)

// openAPIEmit is one document as the emitter built it, with the emitter that learned what it
// declares (the Go type each schema name took, the rawFieldSchemas rows its fields matched).
type openAPIEmit struct {
	spec    *openapi31.Spec
	emitter *openAPIEmitter
}

// openAPIDocuments builds the document of each version of the API, and refuses the emit, naming
// every fault of both, where either document or the emitter's tables are wrong: a row of
// schemaNames or rawFieldSchemas serves both documents, so it is stale only when neither declares
// what it names.
func openAPIDocuments() (map[apiVersion]openAPIEmit, error) {
	documents := map[apiVersion]openAPIEmit{}
	var failures []string
	for _, version := range []apiVersion{apiV1, apiV2} {
		emitter, spec, err := openAPIDocument(version)
		if err != nil {
			return nil, fmt.Errorf("emit the /api/v%d OpenAPI document: %w", version, err)
		}
		for _, failure := range emitter.failures {
			failures = append(failures, fmt.Sprintf("the /api/v%d document: %s", version, failure))
		}
		documents[version] = openAPIEmit{spec: spec, emitter: emitter}
	}
	v1, v2 := documents[apiV1].emitter, documents[apiV2].emitter
	for key := range rawFieldSchemas {
		if !v1.rawFieldsSeen[key] && !v2.rawFieldsSeen[key] {
			failures = append(failures, fmt.Sprintf("rawFieldSchemas names %s, which is no field of "+
				"any type either document describes: drop the row or name the field it meant", key))
		}
	}
	for goType, name := range schemaNames {
		if v1.schemaOwners[name] != goType && v2.schemaOwners[name] != goType {
			failures = append(failures, fmt.Sprintf("schemaNames gives %s the name %s, and neither "+
				"document declares a schema of that type: drop the row or name the type it meant",
				openAPIGoTypeName(goType), name))
		}
	}
	for goType := range itemUnions {
		if name := openAPISchemaName(goType); v1.schemaOwners[name] != goType && v2.schemaOwners[name] != goType {
			failures = append(failures, fmt.Sprintf("itemUnions names %s, and neither document declares "+
				"a schema of that type: drop the row or name the type it meant", openAPIGoTypeName(goType)))
		}
	}
	if len(failures) > 0 {
		sort.Strings(failures)
		return nil, fmt.Errorf("emit the OpenAPI documents:\n\t%s", strings.Join(slices.Compact(failures), "\n\t"))
	}
	return documents, nil
}

// openAPIDocument builds the document of one version, and answers the emitter beside it, whose
// failures are the faults of this document alone. It walks the table with its test hooks in,
// since a hook's route is a route of the table wherever a deployment leaves it out, and marks
// each hook's operation x-test-hook so a reader of the document can tell them apart
// (openAPIHookRoutes).
func openAPIDocument(version apiVersion) (*openAPIEmitter, *openapi31.Spec, error) {
	routes := openAPIRoutes(version)
	emitter, bothDirections := newOpenAPIEmitter(version, routes)
	for _, body := range bothDirections {
		emitter.fail("%s is reflected both as a request body and as a response, and one schema "+
			"cannot answer for both: a request body requires the fields tagged required:\"true\" "+
			"and a response the fields Go's marshaller always writes, so either reading is wrong "+
			"for one of its two directions. Give each direction a Go type of its own.",
			openAPIGoTypeName(body))
	}

	spec := emitter.reflector.SpecEns()
	spec.Openapi = "3.1.0"
	spec.Info.WithTitle("Dispatch HTTP API")
	switch version {
	case apiV2:
		spec.Info.WithVersion("2")
		spec.Info.WithDescription(
			"Generated from the /api/v2 rows of Dispatch's route declarations (one file per route in " +
				"internal/dispatch/api) and the query, body and answer types each row " +
				"declares, by `envoy-dispatch openapi`. Edit those, never this document: it is " +
				"committed so a client's types can be rendered from it, and `envoy-dispatch openapi " +
				"--check` refuses a tree where it is stale. Each operation of a /api/v2 row lists " +
				"the refusal codes it can answer with their statuses (x-refusal-codes): its row's own and " +
				"those of the layers the server runs it behind, but the router's origin, host and forwarded-address " +
				"guards in front of every route (ORIGIN_REFUSED, HOST_MISMATCH, FORWARDED_FOR_INVALID), the test hooks " +
				"(SLOW_WRITE_CUT_OFF) and a server built with no store (DATABASE_UNAVAILABLE). " +
				"The delivery and Legion rows of the INFRA-979 tree are the exception: they keep their " +
				"/api/v1 shape, so their operations list no x-refusal-codes, a query key they do not " +
				"declare is not refused, and their PUT and DELETE take no Idempotency-Key. " +
				"components.x-refusal-codes lists every code /api/v2 can answer, once; every object a " +
				"Go struct answers declares each member it can hold and, unless its type writes its own " +
				"JSON (such as AskApproval), no other.")
	default:
		spec.Info.WithVersion("1")
		spec.Info.WithDescription(
			"Generated from Dispatch's route declarations (one file per route in " +
				"internal/dispatch/api) and the Go types they name (routes_shapes.go) by " +
				"`envoy-dispatch openapi`. Edit those, never " +
				"this document: it is committed so a client's types can be rendered from it, and " +
				"`envoy-dispatch openapi --check` refuses a tree where it is stale.")
	}

	if err := emitter.resolveRawFields(routes); err != nil {
		return nil, nil, err
	}

	hooks := openAPIHookRoutes(version)
	paths := map[string]*openapi31.PathItem{}
	operationIDs := map[string]string{}
	for _, route := range routes {
		name := route.Method + " " + route.Pattern
		operation, err := emitter.operation(route, hooks[name])
		if err != nil {
			return nil, nil, err
		}
		id := *operation.ID
		if taken, clash := operationIDs[id]; clash {
			emitter.fail("operationId %s is taken by both %s and %s", id, taken, name)
		}
		operationIDs[id] = name
		item := paths[route.Pattern]
		if item == nil {
			item = &openapi31.PathItem{}
			paths[route.Pattern] = item
		}
		if err := item.SetOperation(strings.ToLower(route.Method), operation); err != nil {
			return nil, nil, fmt.Errorf("%s: %w", name, err)
		}
	}
	for pattern, item := range paths {
		spec.PathsEns().WithMapOfPathItemValuesItem(pattern, *item)
	}
	if err := emitter.writeItemUnions(); err != nil {
		return nil, nil, err
	}
	if version == apiV2 {
		emitter.writeCodeList(spec)
	}
	return emitter, spec, nil
}

// openAPIRoutes are the routes the document of version describes: every route that version
// serves, with the test hooks in, since a hook's route is a route of the table wherever a
// deployment leaves it out.
func openAPIRoutes(version apiVersion) []apiRoute {
	return servedAt(version, (&server{deps: Deps{TestHooksEnabled: true}}).routes())
}

// openAPIHookRoutes names every route of version the table mounts only with
// Deps.TestHooksEnabled, read as the difference between the two tables rather than listed, so a
// hook added to routes() is marked without this file being touched.
func openAPIHookRoutes(version apiVersion) map[string]bool {
	served := map[string]bool{}
	for _, route := range (&server{}).routes() {
		served[route.Method+" "+route.Pattern] = true
	}
	hooks := map[string]bool{}
	for _, route := range openAPIRoutes(version) {
		name := route.Method + " " + route.Pattern
		if !served[name] {
			hooks[name] = true
		}
	}
	return hooks
}
