package api

// serverRouteState holds route declarations and the catalogs derived from them at registration.
type serverRouteState struct {
	// approveRefusal is the message of every 403 APPROVE_ONLY_TOKEN the approve-only route check
	// answers (approveOnlyRefusalFor), built by register from the rows' approve stamps before any
	// route's handler is.
	approveRefusal string
	// routeIndex and routeIndexV2 are the routes GET /api/v1 and GET /api/v2 list: each version's
	// own, rendered once at mount (register).
	routeIndex   []routeIndexEntry
	routeIndexV2 []routeIndexV2Entry
	// going is the action catalogue GET /api/v1/going/catalogue serves, and goingV2 the one GET
	// /api/v2/going-actions serves: the dispatch tools that write, each held to the rows of its
	// own version of the table this server mounts (going_catalogue.go).
	going   GoingCatalogue
	goingV2 GoingCatalogue
}
