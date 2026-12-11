/*
 * Copyright © 2026 Musing Studio LLC.
 *
 * This file is part of WriteFreely.
 *
 * WriteFreely is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License, included
 * in the LICENSE file source code package.
 */

package writefreely

import (
	"net/http"
	"strings"
)

// redirectCollectionAlias resolves a requested old blog alias through its
// rename history and returns the final alias when that blog still exists.
func redirectCollectionAlias(app *App, alias string) string {
	return app.db.ResolveExistingCollectionRedirect(alias)
}

// collectionRedirectLocation replaces the old collection alias in a request
// path while preserving the rest of the URL, including post slugs, tags,
// pagination, feed suffixes, and query parameters.
func collectionRedirectLocation(r *http.Request, cr *collectionReq, newAlias string) string {
	path := r.URL.Path
	if path == "" {
		path = "/"
	}

	prefix := ""
	oldAlias := ""
	if cr != nil {
		prefix = cr.prefix
		oldAlias = cr.alias
	}
	oldToken := prefix + oldAlias
	newToken := prefix + newAlias

	target := ""
	switch {
	case oldToken != "" && strings.HasPrefix(path, "/"+oldToken):
		target = "/" + newToken + strings.TrimPrefix(path, "/"+oldToken)
	case oldAlias != "" && strings.HasPrefix(path, "/"+oldAlias):
		target = "/" + newAlias + strings.TrimPrefix(path, "/"+oldAlias)
	default:
		target = "/" + newAlias + path
	}

	if r.URL.RawQuery != "" {
		target += "?" + r.URL.RawQuery
	}
	return target
}
