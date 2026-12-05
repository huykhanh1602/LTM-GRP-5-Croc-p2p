import { useMemo } from "react";
import { Activity, AlertTriangle, CheckCircle2, Download, Layers, Upload } from "lucide-react";
import { shortId } from "../lib/format";
import { useSessionStore } from "../store/session";
import { useTransferStore } from "../store/transfer";
import { useUiStore } from "../store/ui";
import type { FilterKey } from "../types";

const FILTERS: { key: FilterKey; label: string; icon: typeof Layers }[] = [
    { key: "all", label: "Tất cả", icon: Layers },
    { key: "downloading", label: "Đang tải", icon: Download },
    { key: "seeding", label: "Đang phát", icon: Upload },
    { key: "completed", label: "Hoàn tất", icon: CheckCircle2 },
    { key: "error", label: "Lỗi", icon: AlertTriangle },
];

function matches(status: string | undefined, filter: FilterKey): boolean {
    if (filter === "all") return true;
    if (!status) return false;
    if (filter === "downloading") return status === "downloading" || status === "paused";
    if (filter === "completed") return status === "completed";
    return status === filter;
}

export function Sidebar() {
    const activeFilter = useUiStore((s) => s.activeFilter);
    const setFilter = useUiStore((s) => s.setFilter);

    // One primitive selector keeps the sidebar out of the 150ms render path.
    const countsKey = useTransferStore((s) => {
        const counts = { all: 0, downloading: 0, seeding: 0, completed: 0, error: 0 };
        for (const id of s.order) {
            counts.all += 1;
            if (matches(s.rows[id]?.status, "downloading")) counts.downloading += 1;
            if (s.rows[id]?.status === "seeding") counts.seeding += 1;
            if (s.rows[id]?.status === "completed") counts.completed += 1;
            if (s.rows[id]?.status === "error") counts.error += 1;
        }
        return `${counts.all},${counts.downloading},${counts.seeding},${counts.completed},${counts.error}`;
    });
    const counts = useMemo(() => {
        const [all, downloading, seeding, completed, error] = countsKey.split(",").map(Number);
        return { all, downloading, seeding, completed, error };
    }, [countsKey]);

    const phase = useSessionStore((s) => s.phase);
    const roomID = useSessionStore((s) => s.roomID);
    const role = useSessionStore((s) => s.role);
    const peersOnline = useSessionStore((s) => s.peersOnline);
    const fingerprint = useSessionStore((s) => s.fingerprint);

    return (
        <aside className="flex min-h-0 flex-col border-r border-line bg-surface">
            <div className="px-3 pb-1 pt-2 text-tiny font-medium text-muted">Trạng thái</div>
            <nav className="flex flex-col">
                {FILTERS.map(({ key, label, icon: Icon }) => {
                    const active = activeFilter === key;
                    return (
                        <button
                            key={key}
                            type="button"
                            onClick={() => setFilter(key)}
                            className={`flex items-center gap-2 px-3 py-[7px] text-left text-[12px] transition-colors duration-150 ${
                                active
                                    ? "border-l-2 border-accent bg-hover text-ink"
                                    : "border-l-2 border-transparent text-muted hover:bg-hover/70 hover:text-ink"
                            }`}
                        >
                            <Icon
                                size={13}
                                strokeWidth={1.5}
                                className={active ? "text-accent" : "text-zinc-500"}
                            />
                            <span className="flex-1 truncate">{label}</span>
                            <span className="num text-tiny text-zinc-500">{counts[key]}</span>
                        </button>
                    );
                })}
            </nav>

            <div className="mt-3 border-t border-line px-3 pb-1 pt-2 text-tiny font-medium text-muted">
                Phòng
            </div>
            <div className="px-3 pb-2">
                {phase === "empty" ? (
                    <div className="flex items-center gap-1.5 text-tiny text-zinc-500">
                        <Activity size={12} strokeWidth={1.5} />
                        Chưa tham gia phòng
                    </div>
                ) : (
                    <div className="space-y-1.5">
                        <div className="truncate font-mono text-tiny text-ink" title={roomID}>
                            {roomID}
                        </div>
                        <div className="flex items-center gap-2 text-tiny">
                            <span
                                className={`rounded border px-1.5 py-px ${role === "Coordinator" ? "border-accent/40 text-accent" : "border-line text-muted"}`}
                            >
                                {role}
                            </span>
                            <span className="flex items-center gap-1 text-muted">
                                <span className="h-1.5 w-1.5 rounded-full bg-ok" aria-hidden />
                                {peersOnline} online
                            </span>
                        </div>
                    </div>
                )}
            </div>

            <div className="mt-auto border-t border-line px-3 py-2">
                <div className="text-tiny text-zinc-600">fingerprint</div>
                <div className="truncate font-mono text-tiny text-muted" title={fingerprint}>
                    {fingerprint ? shortId(fingerprint) : "—"}
                </div>
            </div>
        </aside>
    );
}

export { matches };
