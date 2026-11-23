// Package static embeds the API reference.
package static

import _ "embed"

// OpenAPIHTML is the reference page.
//
//go:embed openapi.html
var OpenAPIHTML []byte

// OpenAPIJSON is the specification.
//
//go:embed openapi.json
var OpenAPIJSON []byte
