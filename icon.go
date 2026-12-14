package main

import _ "embed"

// appIconPNG is the high-resolution Tokyo Night application icon. Wails also
// reads build/appicon.png at build time to generate the embedded Windows
// resource (.syso), while this copy is embedded into the binary so the system
// tray can display it without touching the filesystem.
//
//go:embed build/appicon.png
var appIconPNG []byte
