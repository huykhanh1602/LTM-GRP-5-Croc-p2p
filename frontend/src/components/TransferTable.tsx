import { memo, useEffect, useRef } from "react";
import { Pause, Play, Trash2 } from "lucide-react";
import { api } from "../lib/bridge";
import {
    formatBytes,
    formatEta,
    formatSpeed,
    percent,
    statusLabel,
    statusTone,
} from "../lib/format";
import { useTransferStore } from "../store/transfer";
import { useUiStore } from "../store/ui";
import { matches } from "./Sidebar";
import type { FileRow } from "../types";

const COLUMNS =
    "grid grid-cols-[minmax(0,1fr)_84px_150px_88px_60px_78px_78px_62px] items-center gap-2";

export function TransferTable() {
    const filter = useUiStore((s) => s.activeFilter);
    const selectedFileID = useUiStore((s) => s.selectedFileID);
    const selectFile = useUiStore((s) => s.selectFile);
    const phase = useTransferStore((s) => s.phase);

    // Join the filtered ids into one primitive so the table header only
    // re-renders when the visible set changes, not on every progress tick.
    const idsKey = useTransferStore((s) =>
        s.order.filter((id) => matches(s.rows[id]?.status, filter)).join("|"),
    );
    const ids = idsKey ? idsKey.split("|") : [];

    return (
        <section
            className="flex min-h-0 flex-col border-b border-line bg-app"
            aria-label="Bảng transfers"
        >
            <div className={`${COLUMNS} border-b border-line/70 bg-surface px-3 py-1.5`}>
                <span className="col-head">Tên tệp</span>
                <span className="col-head text-right">Dung lượng</span>
                <span className="col-head">Tiến trình</span>
                <span className="col-head">Trạng thái</span>
                <span className="col-head text-right">Peers</span>
                <span className="col-head text-right">↓ Down</span>
                <span className="col-head text-right">↑ Up</span>
                <span className="col-head text-right">ETA</span>
            </div>

            <div className="min-h-0 flex-1 overflow-y-auto">
                {ids.length === 0 ? (
                    <EmptyState phase={phase} />
                ) : (
                    ids.map((id) => (
                        <TransferRow
                            key={id}
                            id={id}
                            selected={id === selectedFileID}
                            onSelect={() => selectFile(id)}
                        />
                    ))
                )}
            </div>
        </section>
    );
}

function EmptyState({ phase }: { phase: string }) {
    return (
        <div className="flex h-full flex-col items-center justify-center gap-1 px-6 text-center">
            <p className="text-[12.5px] text-zinc-400">
                {phase === "empty" ? "Chưa có tệp trong swarm" : "Swarm đang trống"}
            </p>
            <p className="text-tiny text-zinc-600">
                {phase === "empty"
                    ? "Tạo phòng rồi Share file, hoặc Vào phòng bằng mã PAKE"
                    : "Chia sẻ một tệp để peer khác bắt đầu tải"}
            </p>
        </div>
    );
}

interface RowProps {
    id: string;
    selected: boolean;
    onSelect: () => void;
}

const TransferRow = memo(function TransferRow({ id, selected, onSelect }: RowProps) {
    // Only identity/formatting fields go through React state; every per-tick
    // number is painted straight into the DOM refs below.
    const name = useTransferStore((s) => s.rows[id]?.name ?? "");
    const size = useTransferStore((s) => s.rows[id]?.size ?? 0);
    const status = useTransferStore((s) => s.rows[id]?.status ?? "announced");
    const peers = useTransferStore((s) => s.rows[id]?.peers ?? 0);
    const seeds = useTransferStore((s) => s.rows[id]?.seeds ?? 0);
    const total = useTransferStore((s) => s.rows[id]?.totalChunks ?? 0);

    const barRef = useRef<HTMLSpanElement>(null);
    const pctRef = useRef<HTMLSpanElement>(null);
    const chunkRef = useRef<HTMLSpanElement>(null);
    const downRef = useRef<HTMLSpanElement>(null);
    const upRef = useRef<HTMLSpanElement>(null);
    const etaRef = useRef<HTMLSpanElement>(null);

    useEffect(() => {
        const paint = (row: FileRow | undefined) => {
            if (!row) return;
            const p = percent(row.bytesDone, row.size || 1);
            if (barRef.current) {
                barRef.current.style.transform = `scaleX(${(p / 100).toFixed(4)})`;
                barRef.current.style.background =
                    row.status === "error"
                        ? "#F7768E"
                        : row.status === "paused"
                          ? "#E0AF68"
                          : "#7AA2F7";
            }
            if (pctRef.current) pctRef.current.textContent = `${p.toFixed(p >= 10 ? 0 : 1)}%`;
            if (chunkRef.current)
                chunkRef.current.textContent = `${row.ownedChunks}/${row.totalChunks}`;
            if (downRef.current) downRef.current.textContent = formatSpeed(row.downBps);
            if (upRef.current) upRef.current.textContent = formatSpeed(row.upBps);
            if (etaRef.current) etaRef.current.textContent = formatEta(row.etaSeconds);
        };
        paint(useTransferStore.getState().rows[id]);
        const unsubscribe = useTransferStore.subscribe((state) => paint(state.rows[id]));
        return unsubscribe;
    }, [id]);

    const canPause = status === "downloading" || status === "paused";

    async function toggle(event: React.MouseEvent) {
        event.stopPropagation();
        if (status === "downloading") await api.pauseDownload(id);
        else await api.startDownload(id, useUiStore.getState().saveDir);
    }

    async function drop(event: React.MouseEvent) {
        event.stopPropagation();
        await api.removeTransfer(id);
    }

    return (
        <div
            role="row"
            tabIndex={0}
            onClick={onSelect}
            onKeyDown={(event) => {
                if (event.key === "Enter" || event.key === " ") onSelect();
            }}
            className={`${COLUMNS} group cursor-default border-b border-line/40 px-3 py-[7px] text-table transition-colors duration-150 ${
                selected
                    ? "border-l-2 border-l-accent bg-panel pl-[10px] text-ink"
                    : "border-l-2 border-l-transparent text-zinc-300 hover:bg-panel/60"
            }`}
        >
            <div className="flex min-w-0 items-center gap-2">
                <span className="truncate" title={name}>
                    {name || "—"}
                </span>
                <span className="hidden shrink-0 items-center gap-1 group-hover:flex">
                    {canPause && (
                        <button
                            type="button"
                            className="rounded p-0.5 text-muted hover:bg-panel hover:text-ink"
                            onClick={toggle}
                            aria-label="Tạm dừng"
                        >
                            {status === "paused" ? (
                                <Play size={12} strokeWidth={1.75} />
                            ) : (
                                <Pause size={12} strokeWidth={1.75} />
                            )}
                        </button>
                    )}
                    <button
                        type="button"
                        className="rounded p-0.5 text-muted hover:bg-panel hover:text-danger"
                        onClick={drop}
                        aria-label="Hủy"
                    >
                        <Trash2 size={12} strokeWidth={1.75} />
                    </button>
                </span>
            </div>

            <span className="num text-right text-tiny text-muted">{formatBytes(size)}</span>

            <div className="flex items-center gap-2">
                <span className="relative h-1 flex-1 overflow-hidden rounded-full bg-zinc-800">
                    <span
                        ref={barRef}
                        className="absolute inset-0 origin-left rounded-full"
                        style={{
                            transform: "scaleX(0)",
                            transition: "transform 150ms linear, background-color 150ms linear",
                        }}
                    />
                </span>
                <span
                    ref={pctRef}
                    className="num w-9 shrink-0 text-right text-tiny text-zinc-400"
                />
            </div>

            <div className="flex flex-col leading-tight">
                <span className={`text-tiny font-medium ${statusTone(status)}`}>
                    {statusLabel(status)}
                </span>
                <span ref={chunkRef} className="num text-[10px] text-zinc-600">
                    0/{total}
                </span>
            </div>

            <span className="num text-right text-tiny text-muted">
                {peers}
                <span className="text-zinc-600">/{seeds}</span>
            </span>
            <span ref={downRef} className="num text-right text-tiny text-zinc-300" />
            <span ref={upRef} className="num text-right text-tiny text-zinc-400" />
            <span ref={etaRef} className="num text-right text-tiny text-zinc-500" />
        </div>
    );
});
