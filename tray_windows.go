//go:build windows

package main

import (
	"bytes"
	"encoding/binary"
	"image"
	"image/png"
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
	procLoadImageW                = user32.NewProc("LoadImageW")
	procLoadIconW                 = user32.NewProc("LoadIconW")
	procCreateIconFromResourceEx  = user32.NewProc("CreateIconFromResourceEx")
	procDestroyIcon               = user32.NewProc("DestroyIcon")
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
	hwnd      uintptr
	nid       notifyIconDataW
	ownsIcon  bool
	onShow    func()
	onQuit    func()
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

		// Prefer the icon embedded directly in the binary (//go:embed), so the
		// tray matches the EXE icon even when compiled without Wails resources.
		// Fall back to the resource icon, then the stock Windows application icon.
		hIcon := hiconFromPNG(appIconPNG, 32)
		ownsIcon := hIcon != 0
		if hIcon == 0 {
			hIcon, _, _ = procLoadImageW.Call(hInst, 1, imageIcon, 0, 0, lrDefaultSize|lrShared)
		}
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
			hwnd:     hwnd,
			nid:      nid,
			ownsIcon: ownsIcon,
			onShow:   onShow,
			onQuit:   onQuit,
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
			if trayState.ownsIcon && trayState.nid.hIcon != 0 {
				procDestroyIcon.Call(trayState.nid.hIcon)
			}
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

// hiconFromPNG decodes a PNG embedded in the binary and converts it into a
// 32bpp HICON usable by Shell_NotifyIconW. The image is box-filtered down to
// size×size so the tray icon stays crisp on high-DPI displays.
func hiconFromPNG(pngData []byte, size int) uintptr {
	if len(pngData) == 0 || size <= 0 {
		return 0
	}
	img, err := png.Decode(bytes.NewReader(pngData))
	if err != nil {
		return 0
	}
	pixels := resizeRGBA(img, size) // straight-alpha RGBA, top-down

	rowMask := ((size + 31) / 32) * 4
	xorSize := size * size * 4
	andSize := rowMask * size
	buf := make([]byte, 40+xorSize+andSize)

	le := binary.LittleEndian
	le.PutUint32(buf[0:], 40)             // biSize
	le.PutUint32(buf[4:], uint32(size))   // biWidth
	le.PutUint32(buf[8:], uint32(size*2)) // biHeight (XOR + AND stacked)
	le.PutUint16(buf[12:], 1)             // biPlanes
	le.PutUint16(buf[14:], 32)            // biBitCount
	le.PutUint32(buf[16:], 0)             // biCompression = BI_RGB
	le.PutUint32(buf[20:], uint32(xorSize+andSize))

	// XOR pixel data (BGRA, bottom-up).
	for y := 0; y < size; y++ {
		srcY := size - 1 - y
		for x := 0; x < size; x++ {
			si := (srcY*size + x) * 4
			di := 40 + (y*size+x)*4
			buf[di] = pixels[si+2]   // B
			buf[di+1] = pixels[si+1] // G
			buf[di+2] = pixels[si]   // R
			buf[di+3] = pixels[si+3] // A
		}
	}

	// AND mask (1bpp, bottom-up, rows padded to 32 bits). 1 = transparent.
	andOff := 40 + xorSize
	for y := 0; y < size; y++ {
		srcY := size - 1 - y
		rowOff := andOff + y*rowMask
		for x := 0; x < size; x++ {
			if pixels[(srcY*size+x)*4+3] < 128 {
				buf[rowOff+x/8] |= 1 << uint(7-x%8)
			}
		}
	}

	hIcon, _, _ := procCreateIconFromResourceEx.Call(
		uintptr(unsafe.Pointer(&buf[0])),
		uintptr(len(buf)),
		1,          // fIcon = TRUE
		0x00030000, // dwVer
		uintptr(size),
		uintptr(size),
		0, // LR_DEFAULTCOLOR
	)
	return hIcon
}

// resizeRGBA box-filters src into a size×size straight-alpha RGBA buffer.
func resizeRGBA(src image.Image, size int) []byte {
	b := src.Bounds()
	sw, sh := b.Dx(), b.Dy()
	out := make([]byte, size*size*4)
	if sw <= 0 || sh <= 0 {
		return out
	}
	for y := 0; y < size; y++ {
		y0 := b.Min.Y + y*sh/size
		y1 := b.Min.Y + (y+1)*sh/size
		if y1 <= y0 {
			y1 = y0 + 1
		}
		for x := 0; x < size; x++ {
			x0 := b.Min.X + x*sw/size
			x1 := b.Min.X + (x+1)*sw/size
			if x1 <= x0 {
				x1 = x0 + 1
			}
			var sr, sg, sb, sa float64
			count := float64((x1 - x0) * (y1 - y0))
			for sy := y0; sy < y1; sy++ {
				for sx := x0; sx < x1; sx++ {
					r, g, bb, a := src.At(sx, sy).RGBA()
					sr += float64(r)
					sg += float64(g)
					sb += float64(bb)
					sa += float64(a)
				}
			}
			ar, ag, ab, aa := sr/count, sg/count, sb/count, sa/count
			di := (y*size + x) * 4
			if aa > 0 {
				out[di] = uint8((ar/aa)*255 + 0.5)
				out[di+1] = uint8((ag/aa)*255 + 0.5)
				out[di+2] = uint8((ab/aa)*255 + 0.5)
				out[di+3] = uint8(aa/257 + 0.5)
			}
		}
	}
	return out
}
