// Package migrations embeds the SQL migration files into the binary, so deployments need not ship SQL files separately.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
