import { useMemo } from "react";
import {
    Activity,
    AlertTriangle,
    CheckCircle2,
    Download,
    Layers,
    LogOut,
    Upload,
} from "lucide-react";
import { api } from "../lib/bridge";
import { shortId } from "../lib/format";
import { useBitfieldStore } from "../store/bitfield";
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

    const activeRoomID = useSessionStore((s) => s.roomID);
    const rooms = useSessionStore((s) => s.rooms);
    const fingerprint = useSessionStore((s) => s.fingerprint);
    const setRoom = useSessionStore((s) => s.setRoom);
    const setRooms = useSessionStore((s) => s.setRooms);
    const setFiles = useSessionStore((s) => s.setFiles);
    const toast = useUiStore((s) => s.toast);

    async function handleSwitchRoom(targetID: string) {
        if (targetID === activeRoomID) return;
        try {
            const next = await api.switchRoom(targetID);
            useTransferStore.getState().reset();
            useBitfieldStore.getState().reset();
            useUiStore.getState().selectFile("");
            setRoom(next);
            const [list, snapshot, files] = await Promise.all([
                api.listRooms(),
                api.getSnapshot(),
                api.listFiles(),
            ]);
            setRooms(list);
            setFiles(files ?? []);
            if (snapshot.files?.length) {
                useTransferStore.getState().applySnapshot(snapshot);
            }
        } catch (error) {
            toast(error instanceof Error ? error.message : "Không thể chuyển phòng", "error");
        }
    }

    async function handleLeaveRoom(targetID: string) {
        try {
            await api.leaveRoom(targetID);
            const [next, list, snapshot, files] = await Promise.all([
                api.roomStateNow(),
                api.listRooms(),
                api.getSnapshot(),
                api.listFiles(),
            ]);
            setRooms(list);
            setRoom(next);
            if (next.phase === "empty") {
                useTransferStore.getState().reset();
                useBitfieldStore.getState().reset();
                useUiStore.getState().selectFile("");
            } else {
                useTransferStore.getState().reset();
                useBitfieldStore.getState().reset();
                useUiStore.getState().selectFile("");
                setFiles(files ?? []);
                if (snapshot.files?.length) {
                    useTransferStore.getState().applySnapshot(snapshot);
                }
            }
            toast(`Đã rời phòng ${targetID}`, "info");
        } catch (error) {
            toast(error instanceof Error ? error.message : "Không thể rời phòng", "error");
        }
    }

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

            <div className="mt-3 flex items-center justify-between border-t border-line px-3 pb-1 pt-2 text-tiny font-medium text-muted">
                <span>Phòng</span>
                {rooms.length > 0 && (
                    <span className="num rounded bg-app px-1.5 py-px text-tiny text-accent">
                        {rooms.length}
                    </span>
                )}
            </div>
            <div className="flex min-h-0 flex-1 flex-col overflow-y-auto pb-2">
                {rooms.length === 0 ? (
                    <div className="flex items-center gap-1.5 px-3 py-1 text-tiny text-zinc-500">
                        <Activity size={12} strokeWidth={1.5} />
                        Chưa tham gia phòng
                    </div>
                ) : (
                    <div className="flex flex-col">
                        {rooms.map((room) => {
                            const active = room.roomID === activeRoomID;
                            return (
                                <div
                                    key={room.roomID}
                                    onClick={() => void handleSwitchRoom(room.roomID)}
                                    role="button"
                                    tabIndex={0}
                                    onKeyDown={(event) => {
                                        if (event.key === "Enter" || event.key === " ") {
                                            event.preventDefault();
                                            void handleSwitchRoom(room.roomID);
                                        }
                                    }}
                                    className={`group flex cursor-pointer flex-col gap-1 px-3 py-2 text-left transition-colors duration-150 ${
                                        active
                                            ? "border-l-2 border-accent bg-hover text-ink"
                                            : "border-l-2 border-transparent text-muted hover:bg-hover/70 hover:text-ink"
                                    }`}
                                >
                                    <div className="flex items-center gap-1.5">
                                        <span
                                            className={`flex-1 truncate font-mono text-tiny ${
                                                active ? "font-medium text-ink" : "text-muted group-hover:text-ink"
                                            }`}
                                            title={room.roomID}
                                        >
                                            {room.roomID}
                                        </span>
                                        <button
                                            type="button"
                                            title={`Rời phòng ${room.roomID}`}
                                            aria-label={`Rời phòng ${room.roomID}`}
                                            onClick={(event) => {
                                                event.stopPropagation();
                                                void handleLeaveRoom(room.roomID);
                                            }}
                                            className="rounded p-0.5 text-zinc-500 opacity-70 transition-colors duration-150 hover:bg-app hover:text-danger hover:opacity-100"
                                        >
                                            <LogOut size={11} strokeWidth={1.75} />
                                        </button>
                                    </div>
                                    <div className="flex items-center gap-1.5 text-tiny">
                                        <span
                                            className={`rounded border px-1.5 py-px ${
                                                room.role === "Coordinator"
                                                    ? "border-accent/40 text-accent"
                                                    : "border-line text-muted"
                                            }`}
                                        >
                                            {room.role || "Peer"}
                                        </span>
                                        <span className="num ml-auto flex items-center gap-1 text-muted">
                                            <span
                                                className="h-1.5 w-1.5 rounded-full bg-ok"
                                                aria-hidden
                                            />
                                            {room.peersOnline}
                                        </span>
                                    </div>
                                </div>
                            );
                        })}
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
