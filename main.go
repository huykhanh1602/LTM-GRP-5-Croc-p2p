package main

import (
	"log"

	"github.com/huykhanh1602/croc-p2p/frontend"
	"github.com/wailsapp/wails/v2"
	"github.com/wailsapp/wails/v2/pkg/options"
	"github.com/wailsapp/wails/v2/pkg/options/assetserver"
)

const (
	windowWidth  = 960
	windowHeight = 640
	windowMinW   = 800
	windowMinH   = 540
)

func main() {
	// Single-instance guard: only the first launch owns the p2p node. A second
	// launch asks the running instance to surface its window and exits without
	// creating a duplicate window or network node.
	instance, primary := startSingleInstance()
	if !primary {
		_ = notifyExistingInstance()
		return
	}
	defer instance.Release()

	app := NewApp()
	app.setInstanceReleaser(instance.Release)
	instance.Serve(app.ShowWindow)

	err := wails.Run(&options.App{
		Title:            "croc-p2p",
		Width:            windowWidth,
		Height:           windowHeight,
		MinWidth:         windowMinW,
		MinHeight:        windowMinH,
		DisableResize:    false,
		Frameless:        false,
		BackgroundColour: &options.RGBA{R: 9, G: 9, B: 11, A: 255},
		AssetServer:      &assetserver.Options{Assets: frontend.Assets},
		OnStartup:        app.OnStartup,
		OnBeforeClose:    app.OnBeforeClose,
		OnShutdown:       app.OnShutdown,
		Bind:             []any{app},
	})
	if err != nil {
		log.Fatal(err)
	}
}
