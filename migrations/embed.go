package migrations

import "embed"

// FS embeds SQL migrations applied automatically at startup when DATABASE_URL is configured.
//
//go:embed *.sql
var FS embed.FS
