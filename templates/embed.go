package templates

import "embed"

// FS embeds default notification templates shipped with the binary.
// External templates in TEMPLATES_DIR can override or extend these at runtime.
//
//go:embed email/*
var FS embed.FS
