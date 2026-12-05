import { useEffect, useRef, useState } from "react";
import { api } from "../lib/bridge";
import { bitSet, useBitfieldStore } from "../store/bitfield";
import { useSessionStore } from "../store/session";
import { useTransferStore } from "../store/transfer";

const CELL = 7;
const GAP = 2;
const OWNED = "#9ECE6A";
const PEER_ONLY = "rgba(122, 162, 247, 0.45)";
const MISSING = "#1A1B26";

interface Tip {
    index: number;
    x: number;
    y: number;
}

export function ChunkMapGrid({ fileID }: { fileID: string }) {
    const canvasRef = useRef<HTMLCanvasElement>(null);
    const wrapRef = useRef<HTMLDivElement>(null);
    const selfID = useSessionStore((s) => s.selfID);
    const peerIdsKey = useTransferStore((s) =>
        (s.peersByFile[fileID] ?? []).map((p) => p.peerID).join("|"),
    );

    const [peerView, setPeerView] = useState<string>("");
    const [tip, setTip] = useState<Tip | null>(null);
    const [counts, setCounts] = useState({ owned: 0, peerOnly: 0, missing: 0 });
    const [meta, setMeta] = useState({ total: 0, chunkSize: 0 });

    // Only stream the bitfield while this tab is actually mounted.
    useEffect(() => {
        void api.watchChunks(fileID);
        return () => {
            void api.unwatchChunks();
        };
    }, [fileID]);

    useEffect(() => {
        setPeerView("");
        setTip(null);
    }, [fileID]);

    useEffect(() => {
        const canvas = canvasRef.current;
        const wrap = wrapRef.current;
        if (!canvas || !wrap) return;

        const draw = () => {
            const state = useBitfieldStore.getState();
            if (state.fileID !== fileID || state.total === 0) {
                setMeta({ total: 0, chunkSize: 0 });
                return;
            }
            const width = wrap.clientWidth;
            const height = wrap.clientHeight;
            const dpr = window.devicePixelRatio || 1;
            canvas.width = Math.max(1, Math.floor(width * dpr));
            canvas.height = Math.max(1, Math.floor(height * dpr));
            canvas.style.width = `${width}px`;
            canvas.style.height = `${height}px`;
            const ctx = canvas.getContext("2d");
            if (!ctx) return;
            ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
            ctx.clearRect(0, 0, width, height);

            const cols = Math.max(1, Math.floor((width - 12 + GAP) / (CELL + GAP)));
            const peerBits = peerView ? state.peers[peerView] : undefined;
            let owned = 0;
            let peerOnly = 0;

            for (let i = 0; i < state.total; i += 1) {
                const mine = bitSet(state.selfBits, i);
                const theirs = peerView
                    ? bitSet(peerBits ?? null, i)
                    : bitsInAnyPeer(state.peers, i);
                if (mine) owned += 1;
                else if (theirs) peerOnly += 1;
                ctx.fillStyle = mine ? OWNED : theirs ? PEER_ONLY : MISSING;
                const col = i % cols;
                const row = Math.floor(i / cols);
                const x = 6 + col * (CELL + GAP);
                const y = 6 + row * (CELL + GAP);
                if (y > height) break;
                ctx.fillRect(x, y, CELL, CELL);
            }

            setCounts({ owned, peerOnly, missing: Math.max(0, state.total - owned - peerOnly) });
            setMeta({ total: state.total, chunkSize: state.chunkSize });
        };

        draw();
        const unsubscribe = useBitfieldStore.subscribe(draw);
        const observer = new ResizeObserver(draw);
        observer.observe(wrap);
        return () => {
            unsubscribe();
            observer.disconnect();
        };
    }, [fileID, peerView]);

    function onMove(event: React.MouseEvent<HTMLCanvasElement>) {
        const rect = event.currentTarget.getBoundingClientRect();
        const x = event.clientX - rect.left;
        const y = event.clientY - rect.top;
        const cols = Math.max(1, Math.floor((rect.width - 12 + GAP) / (CELL + GAP)));
        const col = Math.floor((x - 6) / (CELL + GAP));
        const row = Math.floor((y - 6) / (CELL + GAP));
        const index = row * cols + col;
        if (col < 0 || row < 0 || index >= meta.total) {
            setTip(null);
            return;
        }
        setTip({ index, x, y });
    }

    const coverage = meta.total ? ((counts.owned / meta.total) * 100).toFixed(0) : "0";
    const peerOptions = peerIdsKey ? peerIdsKey.split("|") : [];

    return (
        <div className="flex h-full min-h-0 flex-col">
            <div className="flex shrink-0 flex-wrap items-center gap-x-3 gap-y-1 px-3 py-1.5 text-tiny text-muted">
                <span className="flex items-center gap-1">
                    <span className="h-2 w-2 rounded-[2px]" style={{ background: OWNED }} /> đã có{" "}
                    {counts.owned}
                </span>
                <span className="flex items-center gap-1">
                    <span className="h-2 w-2 rounded-[2px]" style={{ background: PEER_ONLY }} />{" "}
                    peer có {counts.peerOnly}
                </span>
                <span className="flex items-center gap-1">
                    <span className="h-2 w-2 rounded-[2px]" style={{ background: MISSING }} /> chưa
                    có {counts.missing}
                </span>
                <span className="num text-zinc-500">
                    {meta.total} chunks ·{" "}
                    {meta.chunkSize ? `${Math.round(meta.chunkSize / 1024)} KiB` : "—"}
                </span>
                <span className="num text-accent">{coverage}%</span>
                <label className="ml-auto flex items-center gap-1 text-zinc-500">
                    bitfield
                    <select
                        value={peerView}
                        onChange={(event) => setPeerView(event.target.value)}
                        className="rounded border border-line bg-app px-1 py-0.5 font-mono text-[11px] text-zinc-300 outline-none focus:border-accent/60"
                    >
                        <option value="">mọi peer</option>
                        {peerOptions.map((id) => (
                            <option key={id} value={id}>
                                {id === selfID ? "Bạn" : id.slice(0, 4) + "…" + id.slice(-4)}
                            </option>
                        ))}
                    </select>
                </label>
            </div>

            <div
                ref={wrapRef}
                className="relative min-h-0 flex-1 overflow-hidden px-0"
                onMouseLeave={() => setTip(null)}
            >
                <canvas ref={canvasRef} className="absolute inset-0" onMouseMove={onMove} />
                {meta.total === 0 && (
                    <div className="absolute inset-0 flex items-center justify-center text-tiny text-zinc-600">
                        Chưa có bitfield cho tệp này
                    </div>
                )}
                {tip && (
                    <div
                        className="pointer-events-none absolute z-10 rounded border border-line bg-panel px-1.5 py-1 font-mono text-[10px] text-zinc-300"
                        style={{
                            left: Math.min(tip.x + 10, (wrapRef.current?.clientWidth ?? 200) - 140),
                            top: tip.y + 10,
                        }}
                    >
                        #{tip.index} ·{" "}
                        {bitSet(useBitfieldStore.getState().selfBits, tip.index)
                            ? "đã có"
                            : "chưa có"}
                    </div>
                )}
            </div>
        </div>
    );
}

function bitsInAnyPeer(peers: Record<string, Uint8Array>, index: number): boolean {
    for (const bits of Object.values(peers)) {
        if (bitSet(bits, index)) return true;
    }
    return false;
}
