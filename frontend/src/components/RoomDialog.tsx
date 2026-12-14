import { useEffect, useState } from "react";
import { FolderOpen, Loader2 } from "lucide-react";
import { api } from "../lib/bridge";
import { groupCode } from "../lib/format";
import { useBitfieldStore } from "../store/bitfield";
import { useSessionStore } from "../store/session";
import { useTransferStore } from "../store/transfer";
import { useUiStore } from "../store/ui";
import { CloseButton } from "./TopToolbar";
import type { DialogKind } from "../types";

export function RoomDialog({ kind }: { kind: Exclude<DialogKind, null> }) {
    const close = () => useUiStore.getState().openDialog(null);
    const setRoom = useSessionStore((s) => s.setRoom);
    const setRooms = useSessionStore((s) => s.setRooms);
    const setFiles = useSessionStore((s) => s.setFiles);
    const toast = useUiStore((s) => s.toast);
    const saveDir = useUiStore((s) => s.saveDir);
    const setSaveDir = useUiStore((s) => s.setSaveDir);

    const [code, setCode] = useState("");
    const [working, setWorking] = useState(false);

    useEffect(() => {
        let alive = true;
        if (kind === "create") {
            api.generateRoomCode()
                .then((generated) => {
                    if (alive) setCode(generated);
                })
                .catch(() => undefined);
        }
        return () => {
            alive = false;
        };
    }, [kind]);

    useEffect(() => {
        const onKey = (event: KeyboardEvent) => {
            if (event.key === "Escape") close();
        };
        window.addEventListener("keydown", onKey);
        return () => window.removeEventListener("keydown", onKey);
    }, []);

    async function submit() {
        const normalized = code.replace(/[^A-Za-z0-9]/g, "").toUpperCase();
        if (normalized.length < 6) {
            toast("Mã phòng cần ít nhất 6 ký tự", "error");
            return;
        }
        try {
            setWorking(true);
            const room =
                kind === "create"
                    ? await api.createRoom(normalized)
                    : await api.joinRoom(normalized, normalized);
            useTransferStore.getState().reset();
            useBitfieldStore.getState().reset();
            useUiStore.getState().selectFile("");
            setRoom(room);
            const [rooms, snapshot, files] = await Promise.all([
                api.listRooms(),
                api.getSnapshot(),
                api.listFiles(),
            ]);
            setRooms(rooms);
            setFiles(files ?? []);
            if (snapshot.files?.length) {
                useTransferStore.getState().applySnapshot(snapshot);
            }
            toast(kind === "create" ? "Đã tạo phòng" : "Đã vào phòng", "success");
            close();
        } catch (error) {
            toast(error instanceof Error ? error.message : "Không kết nối được relay", "error");
        } finally {
            setWorking(false);
        }
    }

    async function pickDir() {
        try {
            const dir = await api.pickSaveDir();
            if (dir) setSaveDir(dir);
        } catch {
            // Directory picker is unavailable in the browser preview.
        }
    }

    return (
        <div
            className="fixed inset-0 z-40 flex items-start justify-center bg-black/50 pt-24"
            onMouseDown={close}
        >
            <div
                className="appear w-[320px] rounded-md border border-line bg-panel p-3"
                onMouseDown={(event) => event.stopPropagation()}
                role="dialog"
                aria-label={kind === "create" ? "Tạo phòng" : "Vào phòng"}
            >
                <div className="mb-2 flex items-center justify-between">
                    <h2 className="text-[12.5px] font-medium text-ink">
                        {kind === "create" ? "Tạo phòng phát sóng" : "Vào phòng bằng mã"}
                    </h2>
                    <CloseButton onClick={close} />
                </div>

                <label className="mb-1 block text-tiny text-muted" htmlFor="room-code">
                    Mã phòng PAKE
                </label>
                <input
                    id="room-code"
                    className="field uppercase"
                    value={groupCode(code)}
                    onChange={(event) =>
                        setCode(event.target.value.toUpperCase().replace(/[^A-Z0-9 ]/g, ""))
                    }
                    placeholder="K7QX2 M9AE4"
                    spellCheck={false}
                    autoFocus
                    onKeyDown={(event) => {
                        if (event.key === "Enter") void submit();
                    }}
                />

                {kind === "join" && (
                    <>
                        <label className="mb-1 mt-2 block text-tiny text-muted">Thư mục lưu</label>
                        <button
                            type="button"
                            onClick={pickDir}
                            className="flex w-full items-center gap-1.5 rounded border border-line bg-app px-2 py-1.5 text-left text-tiny text-muted transition-colors duration-150 hover:border-zinc-700 hover:bg-hover hover:text-ink"
                        >
                            <FolderOpen size={13} strokeWidth={1.5} />
                            <span className="truncate font-mono">{saveDir || "Chọn thư mục…"}</span>
                        </button>
                    </>
                )}

                <p className="mt-2 text-tiny leading-4 text-zinc-500">
                    {kind === "create"
                        ? "Chia sẻ mã này cho peer khác. Mã cũng là khóa PAKE của phòng."
                        : "Nhập đúng mã người gửi chia sẻ để bắt tay PAKE qua relay."}
                </p>

                <div className="mt-3 flex justify-end gap-1.5">
                    <button type="button" className="btn" onClick={close} disabled={working}>
                        Hủy
                    </button>
                    <button
                        type="button"
                        className="btn btn-accent"
                        onClick={submit}
                        disabled={working}
                    >
                        {working && (
                            <Loader2 size={12} strokeWidth={1.75} className="animate-spin" />
                        )}
                        {kind === "create" ? "Tạo phòng" : "Kết nối"}
                    </button>
                </div>
            </div>
        </div>
    );
}
