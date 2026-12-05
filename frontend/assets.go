// Package frontend embeds the Vite build so the Wails binary can serve the UI
// without any files next to the executable.
package frontend

import "embed"

// Assets is the compiled React application (frontend/dist).
//
//go:embed all:dist
var Assets embed.FS
