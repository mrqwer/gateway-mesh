// Package migrations embeds user-service's SQL migrations into the binary
// so the service can self-migrate on boot with no separate deploy step.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
