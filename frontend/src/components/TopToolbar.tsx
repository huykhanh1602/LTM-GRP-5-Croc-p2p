import { useEffect, useState } from "react";
import { Check, Copy, Download, FileUp, LogIn, Pause, Play, Plus, X } from "lucide-react";
import { api } from "../lib/bridge";
import { groupCode, statusLabel } from "../lib/format";
import { useSessionStore } from "../store/session";
import { useTransferStore } from "../store/transfer";
import { useUiStore } from "../store/ui";
import { RoomDialog } from "./RoomDialog";

export function TopToolbar() {
    const phase = useSessionStore((s) => s.phase);
    const code = useSessionStore((s) => s.code);
    const relay = useSessionStore((s) => s.relay);
    const selectedFileID = useUiStore((s) => s.selectedFileID);
    const dialog = useUiStore((s) => s.dialog);
    const openDialog = useUiStore((s) => s.openDialog);
    const busy = useUiStore((s) => s.busy);
    const setBusy = useUiStore((s) => s.setBusy);
    const toast = useUiStore((s) => s.toast);

    const selectedStatus = useTransferStore((s) =>
        selectedFileID ? s.rows[selectedFileID]?.status : undefined,
    );
    const hasRoom = phase !== "empty";
    const [copied, setCopied] = useState(false);

    useEffect(() => {
        if (!copied) return;
        const timer = window.setTimeout(() => setCopied(false), 1500);
        return () => window.clearTimeout(timer);
    }, [copied]);

    async function copyCode() {
        if (!code) return;
        await api.copyText(code);
        setCopied(true);
    }

    async function pickAndShare() {
        if (!hasRoom) {
            toast("Tạo hoặc vào phòng trước khi chia sẻ tệp", "error");
            return;
        }
        try {
            setBusy(true);
            const files = await api.pickFiles();
            if (!files.length) return;
            const metas = await api.shareFiles(files.map((f) => f.path));
            toast(`Đã chia sẻ ${metas.length} tệp`, "success");
        } catch (error) {
            toast(error instanceof Error ? error.message : "Chia sẻ thất bại", "error");
        } finally {
            setBusy(false);
        }
    }

    async function downloadSelected() {
        if (!selectedFileID) {
            toast("Chọn một tệp trong bảng để tải", "error");
            return;
        }
        try {
            const saveDir = useUiStore.getState().saveDir || (await api.pickSaveDir());
            if (!saveDir) return;
            useUiStore.getState().setSaveDir(saveDir);
            await api.startDownload(selectedFileID, saveDir);
        } catch (error) {
            toast(error instanceof Error ? error.message : "Tải thất bại", "error");
        }
    }

    async function togglePause() {
        if (!selectedFileID) return;
        try {
            if (selectedStatus === "downloading") {
                await api.pauseDownload(selectedFileID);
            } else if (selectedStatus === "paused") {
                const saveDir = useUiStore.getState().saveDir;
                await api.startDownload(selectedFileID, saveDir);
            }
        } catch (error) {
            toast(error instanceof Error ? error.message : "Không đổi được trạng thái", "error");
        }
    }

    const canPause = selectedStatus === "downloading" || selectedStatus === "paused";

    return (
        <>
            <header className="flex items-center gap-2 border-b border-line bg-surface px-3">
                <div className="flex items-baseline gap-2 pr-1">
                    <span className="text-[13px] font-semibold tracking-tight text-ink">
                        croc-p2p
                    </span>
                    <span
                        className="flex items-center gap-1 text-tiny text-muted"
                        title={`Relay ${relay.addr}`}
                    >
                        <span
                            className={`h-1.5 w-1.5 rounded-full ${relay.online ? "bg-ok" : "bg-zinc-600"}`}
                            aria-hidden
                        />
                        relay
                    </span>
                </div>

                <div className="h-4 w-px bg-line" />

                <button
                    type="button"
                    className="btn"
                    onClick={() => openDialog("create")}
                    disabled={busy}
                >
                    <Plus size={13} strokeWidth={1.75} />
                    Tạo phòng
                </button>
                <button
                    type="button"
                    className="btn"
                    onClick={() => openDialog("join")}
                    disabled={busy}
                >
                    <LogIn size={13} strokeWidth={1.75} />
                    Vào phòng
                </button>
                <button type="button" className="btn" onClick={pickAndShare} disabled={busy}>
                    <FileUp size={13} strokeWidth={1.75} />
                    Share
                </button>
                <button
                    type="button"
                    className="btn btn-accent"
                    onClick={downloadSelected}
                    disabled={!selectedFileID}
                >
                    <Download size={13} strokeWidth={1.75} />
                    Tải
                </button>
                <button
                    type="button"
                    className="btn"
                    onClick={togglePause}
                    disabled={!canPause}
                    title={selectedStatus ? statusLabel(selectedStatus) : "Chọn tệp đang tải"}
                >
                    {selectedStatus === "paused" ? (
                        <Play size={13} strokeWidth={1.75} />
                    ) : (
                        <Pause size={13} strokeWidth={1.75} />
                    )}
                    {selectedStatus === "paused" ? "Tiếp" : "Dừng"}
                </button>

                <div className="ml-auto flex min-w-0 items-center gap-1">
                    {code ? (
                        <button
                            type="button"
                            onClick={copyCode}
                            title="Sao chép mã phòng PAKE"
                            className="group flex items-center gap-2 rounded border border-line bg-app px-2 py-1 font-mono text-[12px] tabular-nums text-ink transition-colors duration-150 hover:border-zinc-700 hover:bg-hover active:scale-[0.98]"
                        >
                            <span className="truncate">{groupCode(code)}</span>
                            {copied ? (
                                <Check size={12} strokeWidth={1.75} className="text-ok" />
                            ) : (
                                <Copy
                                    size={12}
                                    strokeWidth={1.75}
                                    className="text-muted group-hover:text-ink"
                                />
                            )}
                        </button>
                    ) : (
                        <span className="font-mono text-tiny text-zinc-600">mã —</span>
                    )}
                </div>
            </header>
            {dialog && <RoomDialog kind={dialog} />}
        </>
    );
}

export function CloseButton({ onClick }: { onClick: () => void }) {
    return (
        <button
            type="button"
            onClick={onClick}
            className="rounded p-1 text-muted transition-colors duration-150 hover:bg-hover hover:text-ink"
            aria-label="Đóng"
        >
            <X size={14} strokeWidth={1.75} />
        </button>
    );
}
