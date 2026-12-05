import { useSessionStore } from "../store/session";
import { useTransferStore } from "../store/transfer";
import { useUiStore } from "../store/ui";
import { ChunkMapGrid } from "./ChunkMapGrid";
import { GeneralTab } from "./GeneralTab";
import { PeersTable } from "./PeersTable";
import type { InspectorTab } from "../types";

const TABS: { key: InspectorTab; label: string }[] = [
    { key: "peers", label: "Peers" },
    { key: "chunks", label: "Chunks" },
    { key: "general", label: "General" },
];

export function Inspector() {
    const selectedFileID = useUiStore((s) => s.selectedFileID);
    const tab = useUiStore((s) => s.inspectorTab);
    const setTab = useUiStore((s) => s.setInspectorTab);
    const name = useTransferStore((s) => (selectedFileID ? s.rows[selectedFileID]?.name : ""));
    const role = useSessionStore((s) => s.role);
    const hasFile = Boolean(selectedFileID);

    return (
        <section className="flex min-h-0 flex-col bg-surface" aria-label="Inspector">
            <div className="flex h-[30px] shrink-0 items-center gap-1 border-b border-line px-2">
                <div className="flex items-center gap-1">
                    {TABS.map(({ key, label }) => {
                        const active = tab === key;
                        return (
                            <button
                                key={key}
                                type="button"
                                disabled={!hasFile}
                                onClick={() => setTab(key)}
                                className={`rounded px-2 py-[3px] text-tiny font-medium transition-colors duration-150 disabled:opacity-40 ${
                                    active
                                        ? "bg-hover text-ink"
                                        : "text-muted hover:bg-hover/60 hover:text-ink"
                                }`}
                            >
                                {label}
                            </button>
                        );
                    })}
                </div>
                <div className="ml-auto flex min-w-0 items-center gap-2 text-tiny text-zinc-500">
                    <span className="max-w-[220px] truncate" title={name}>
                        {name}
                    </span>
                    <span className="rounded border border-ok/30 px-1.5 py-px font-mono text-[10px] text-ok">
                        AES-256-GCM
                    </span>
                    <span className="rounded border border-line px-1.5 py-px text-[10px] text-muted">
                        {role || "Peer"}
                    </span>
                </div>
            </div>

            <div className="min-h-0 flex-1 overflow-hidden">
                {!hasFile ? (
                    <div className="flex h-full items-center justify-center text-tiny text-zinc-600">
                        Chọn một tệp phía trên để xem chi tiết
                    </div>
                ) : tab === "peers" ? (
                    <PeersTable fileID={selectedFileID} />
                ) : tab === "chunks" ? (
                    <ChunkMapGrid fileID={selectedFileID} />
                ) : (
                    <GeneralTab fileID={selectedFileID} />
                )}
            </div>
        </section>
    );
}
