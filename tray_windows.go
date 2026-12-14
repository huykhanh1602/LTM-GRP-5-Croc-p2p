//go:build windows

package main

import (
	"runtime"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	trayCallbackMsg = 0x0400 + 42 // WM_USER + 42

	trayMenuShowID = 1001
	trayMenuQuitID = 1002

	nimAdd    = 0x00000000
	nimDelete = 0x00000002

	nifMessage = 0x00000001
	nifIcon    = 0x00000002
	nifTip     = 0x00000004

	wmClose         = 0x0010
	wmDestroy       = 0x0002
	wmCommand       = 0x0111
	wmLButtonUp     = 0x0202
	wmLButtonDblClk = 0x0203
	wmRButtonUp     = 0x0205
	wmContextMenu   = 0x007B

	mfString     = 0x00000000
	mfSeparator  = 0x00000800
	tpmReturnCmd = 0x0100
	tpmLeftAlign = 0x0000
	tpmBottomAlign = 0x0020

	imageIcon      = 1
	lrDefaultSize  = 0x00000040
	lrShared       = 0x00008000
	idiApplication = 32512
)

var (
	user32   = windows.NewLazySystemDLL("user32.dll")
	shell32  = windows.NewLazySystemDLL("shell32.dll")
	kernel32 = windows.NewLazySystemDLL("kernel32.dll")

	procRegisterClassExW   = user32.NewProc("RegisterClassExW")
	procCreateWindowExW    = user32.NewProc("CreateWindowExW")
	procDefWindowProcW     = user32.NewProc("DefWindowProcW")
	procDestroyWindow      = user32.NewProc("DestroyWindow")
	procGetMessageW        = user32.NewProc("GetMessageW")
	procTranslateMessage   = user32.NewProc("TranslateMessage")
	procDispatchMessageW   = user32.NewProc("DispatchMessageW")
	procPostMessageW       = user32.NewProc("PostMessageW")
	procPostQuitMessage    = user32.NewProc("PostQuitMessage")
	procLoadImageW         = user32.NewProc("LoadImageW")
	procLoadIconW          = user32.NewProc("LoadIconW")
	procCreatePopupMenu    = user32.NewProc("CreatePopupMenu")
	procAppendMenuW        = user32.NewProc("AppendMenuW")
	procTrackPopupMenu     = user32.NewProc("TrackPopupMenu")
	procDestroyMenu        = user32.NewProc("DestroyMenu")
	procGetCursorPos       = user32.NewProc("GetCursorPos")
	procSetForegroundWin   = user32.NewProc("SetForegroundWindow")
	procShellNotifyIconW   = shell32.NewProc("Shell_NotifyIconW")
	procGetModuleHandleW   = kernel32.NewProc("GetModuleHandleW")
)

type wndClassExW struct {
	cbSize        uint32
	style         uint32
	lpfnWndProc   uintptr
	cbClsExtra    int32
	cbWndExtra    int32
	hInstance     uintptr
	hIcon         uintptr
	hCursor       uintptr
	hbrBackground uintptr
	lpszMenuName  *uint16
	lpszClassName *uint16
	hIconSm       uintptr
}

type winPoint struct {
	x, y int32
}

type winMsg struct {
	hwnd    uintptr
	message uint32
	wParam  uintptr
	lParam  uintptr
	time    uint32
	pt      winPoint
}

type guid struct {
	data1 uint32
	data2 uint16
	data3 uint16
	data4 [8]byte
}

type notifyIconDataW struct {
	cbSize           uint32
	hWnd             uintptr
	uID              uint32
	uFlags           uint32
	uCallbackMessage uint32
	hIcon            uintptr
	szTip            [128]uint16
	dwState          uint32
	dwStateMask      uint32
	szInfo           [256]uint16
	uVersion         uint32
	szInfoTitle      [64]uint16
	dwInfoFlags      uint32
	guidItem         guid
	hBalloonIcon     uintptr
}

type trayInstance struct {
	hwnd   uintptr
	nid    notifyIconDataW
	onShow func()
	onQuit func()
}

var (
	trayMu    sync.Mutex
	trayState *trayInstance
	trayProc  = syscall.NewCallback(trayWndProc)
)

// startSystemTray registers a Windows notification area icon with "Mở croc-p2p"
// and "Thoát hẳn" context menu items. The returned function removes the icon
// and stops the message loop.
func startSystemTray(onShow, onQuit func()) func() {
	ready := make(chan uintptr, 1)
	done := make(chan struct{})

	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		defer close(done)

		hInst, _, _ := procGetModuleHandleW.Call(0)
		className, _ := windows.UTF16PtrFromString("CrocP2PTrayWindow")
		title, _ := windows.UTF16PtrFromString("croc-p2p")

		wc := wndClassExW{
			cbSize:        uint32(unsafe.Sizeof(wndClassExW{})),
			lpfnWndProc:   trayProc,
			hInstance:     hInst,
			lpszClassName: className,
		}
		procRegisterClassExW.Call(uintptr(unsafe.Pointer(&wc)))

		hwnd, _, _ := procCreateWindowExW.Call(
			0,
			uintptr(unsafe.Pointer(className)),
			uintptr(unsafe.Pointer(title)),
			0, 0, 0, 0, 0,
			0, 0, hInst, 0,
		)
		if hwnd == 0 {
			ready <- 0
			return
		}

		// Load the app's own embedded icon (resource ID 1 in Wails builds),
		// falling back to the standard Windows application icon.
		hIcon, _, _ := procLoadImageW.Call(hInst, 1, imageIcon, 0, 0, lrDefaultSize|lrShared)
		if hIcon == 0 {
			hIcon, _, _ = procLoadIconW.Call(0, idiApplication)
		}

		var nid notifyIconDataW
		nid.cbSize = uint32(unsafe.Sizeof(nid))
		nid.hWnd = hwnd
		nid.uID = 1
		nid.uFlags = nifMessage | nifIcon | nifTip
		nid.uCallbackMessage = trayCallbackMsg
		nid.hIcon = hIcon
		tip, _ := windows.UTF16FromString("croc-p2p - Chia sẻ file P2P")
		copy(nid.szTip[:], tip)

		trayMu.Lock()
		trayState = &trayInstance{
			hwnd:   hwnd,
			nid:    nid,
			onShow: onShow,
			onQuit: onQuit,
		}
		trayMu.Unlock()

		procShellNotifyIconW.Call(nimAdd, uintptr(unsafe.Pointer(&nid)))
		ready <- hwnd

		var msg winMsg
		for {
			ret, _, _ := procGetMessageW.Call(uintptr(unsafe.Pointer(&msg)), 0, 0, 0)
			if int32(ret) <= 0 {
				break
			}
			procTranslateMessage.Call(uintptr(unsafe.Pointer(&msg)))
			procDispatchMessageW.Call(uintptr(unsafe.Pointer(&msg)))
		}

		trayMu.Lock()
		if trayState != nil && trayState.hwnd == hwnd {
			procShellNotifyIconW.Call(nimDelete, uintptr(unsafe.Pointer(&trayState.nid)))
			trayState = nil
		}
		trayMu.Unlock()
	}()

	hwnd := <-ready
	var once sync.Once
	return func() {
		once.Do(func() {
			if hwnd != 0 {
				procPostMessageW.Call(hwnd, wmClose, 0, 0)
			}
			<-done
		})
	}
}

func trayWndProc(hwnd uintptr, msg uint32, wParam, lParam uintptr) uintptr {
	switch msg {
	case trayCallbackMsg:
		switch uint32(lParam) {
		case wmLButtonUp, wmLButtonDblClk:
			trayMu.Lock()
			st := trayState
			trayMu.Unlock()
			if st != nil && st.onShow != nil {
				go st.onShow()
			}
		case wmRButtonUp, wmContextMenu:
			showTrayMenu(hwnd)
		}
		return 0
	case wmCommand:
		id := uint32(wParam & 0xFFFF)
		trayMu.Lock()
		st := trayState
		trayMu.Unlock()
		if st != nil {
			switch id {
			case trayMenuShowID:
				if st.onShow != nil {
					go st.onShow()
				}
			case trayMenuQuitID:
				if st.onQuit != nil {
					go st.onQuit()
				}
			}
		}
		return 0
	case wmClose:
		procDestroyWindow.Call(hwnd)
		return 0
	case wmDestroy:
		procPostQuitMessage.Call(0)
		return 0
	}
	ret, _, _ := procDefWindowProcW.Call(hwnd, uintptr(msg), wParam, lParam)
	return ret
}

func showTrayMenu(hwnd uintptr) {
	menu, _, _ := procCreatePopupMenu.Call()
	if menu == 0 {
		return
	}
	defer procDestroyMenu.Call(menu)

	showText, _ := windows.UTF16PtrFromString("Mở croc-p2p")
	quitText, _ := windows.UTF16PtrFromString("Thoát hẳn")
	procAppendMenuW.Call(menu, mfString, trayMenuShowID, uintptr(unsafe.Pointer(showText)))
	procAppendMenuW.Call(menu, mfSeparator, 0, 0)
	procAppendMenuW.Call(menu, mfString, trayMenuQuitID, uintptr(unsafe.Pointer(quitText)))

	var pt winPoint
	procGetCursorPos.Call(uintptr(unsafe.Pointer(&pt)))
	procSetForegroundWin.Call(hwnd)

	cmd, _, _ := procTrackPopupMenu.Call(
		menu,
		tpmLeftAlign|tpmBottomAlign|tpmReturnCmd,
		uintptr(pt.x),
		uintptr(pt.y),
		0,
		hwnd,
		0,
	)
	if cmd != 0 {
		procPostMessageW.Call(hwnd, wmCommand, cmd, 0)
	}
}
