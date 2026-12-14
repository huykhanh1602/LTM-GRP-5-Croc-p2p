import { useEffect, useRef, useState } from "react";
import { api } from "../lib/bridge";
import { bitSet, useBitfieldStore } from "../store/bitfield";
import { useSessionStore } from "../store/session";
import { useTransferStore } from "../store/transfer";

const CELL = 7;
const GAP = 2;
const PAD = 6;

// 32-bit little-endian ABGR colors for the ImageData pixel buffer.
const COLOR_OWNED = 0xff6ace9e; // #9ECE6A
const COLOR_PEER_ONLY = 0x73f7a27a; // rgba(122, 162, 247, 0.45)
const COLOR_MISSING = 0xff261b1a; // #1A1B26

interface GridFrame {
    width: number;
    height: number;
    image: ImageData;
    pixels: Uint32Array;
}

interface Tip {
    index: number;
    x: number;
    y: number;
}

export function ChunkMapGrid({ fileID }: { fileID: string }) {
    const canvasRef = useRef<HTMLCanvasElement>(null);
    const wrapRef = useRef<HTMLDivElement>(null);
    const frameRef = useRef<GridFrame | null>(null);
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
            const ctx = canvas.getContext("2d");
            if (!ctx) return;
            if (state.fileID !== fileID || state.total === 0) {
                setMeta((prev) =>
                    prev.total === 0 && prev.chunkSize === 0 ? prev : { total: 0, chunkSize: 0 },
                );
                ctx.clearRect(0, 0, canvas.width, canvas.height);
                return;
            }

            const width = wrap.clientWidth;
            const height = wrap.clientHeight;
            const dpr = window.devicePixelRatio || 1;
            const targetW = Math.max(1, Math.floor(width * dpr));
            const targetH = Math.max(1, Math.floor(height * dpr));
            if (canvas.width !== targetW || canvas.height !== targetH) {
                canvas.width = targetW;
                canvas.height = targetH;
                canvas.style.width = `${width}px`;
                canvas.style.height = `${height}px`;
                frameRef.current = null;
            }

            // Reuse a device-pixel ImageData buffer so thousands of chunks can
            // be painted with typed-array fills instead of one fillRect each.
            let frame = frameRef.current;
            if (!frame || frame.width !== targetW || frame.height !== targetH) {
                const image = ctx.createImageData(targetW, targetH);
                frame = {
                    width: targetW,
                    height: targetH,
                    image,
                    pixels: new Uint32Array(image.data.buffer),
                };
                frameRef.current = frame;
            }
            const { pixels } = frame;
            pixels.fill(0);

            const cols = Math.max(1, Math.floor((width - PAD * 2 + GAP) / (CELL + GAP)));
            const selfBits = state.selfBits;
            // Collapse every peer's bitfield into a single OR mask once per
            // frame, turning O(chunks × peers) into O(chunks + peers).
            const peerBits = peerView ? (state.peers[peerView] ?? null) : mergeBits(state.peers);
            const cellPx = Math.max(1, Math.round(CELL * dpr));
            const gapPx = Math.max(1, Math.round(GAP * dpr));
            const padPx = Math.round(PAD * dpr);
            const stride = cellPx + gapPx;

            let owned = 0;
            let peerOnly = 0;
            for (let i = 0; i < state.total; i += 1) {
                const col = i % cols;
                const row = Math.floor(i / cols);
                const x = padPx + col * stride;
                const y = padPx + row * stride;
                if (y >= targetH) break;

                const mine = bitSet(selfBits, i);
                const theirs = bitSet(peerBits, i);
                let color: number;
                if (mine) {
                    owned += 1;
                    color = COLOR_OWNED;
                } else if (theirs) {
                    peerOnly += 1;
                    color = COLOR_PEER_ONLY;
                } else {
                    color = COLOR_MISSING;
                }

                if (x >= targetW) continue;
                const xEnd = Math.min(x + cellPx, targetW);
                const yEnd = Math.min(y + cellPx, targetH);
                for (let py = y; py < yEnd; py += 1) {
                    pixels.fill(color, py * targetW + x, py * targetW + xEnd);
                }
            }
            ctx.putImageData(frame.image, 0, 0);

            const missing = Math.max(0, state.total - owned - peerOnly);
            setCounts((prev) =>
                prev.owned === owned && prev.peerOnly === peerOnly && prev.missing === missing
                    ? prev
                    : { owned, peerOnly, missing },
            );
            setMeta((prev) =>
                prev.total === state.total && prev.chunkSize === state.chunkSize
                    ? prev
                    : { total: state.total, chunkSize: state.chunkSize },
            );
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
        const cols = Math.max(1, Math.floor((rect.width - PAD * 2 + GAP) / (CELL + GAP)));
        const col = Math.floor((x - PAD) / (CELL + GAP));
        const row = Math.floor((y - PAD) / (CELL + GAP));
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
                    <span className="h-2 w-2 rounded-[2px]" style={{ background: "#9ECE6A" }} /> đã
                    có {counts.owned}
                </span>
                <span className="flex items-center gap-1">
                    <span
                        className="h-2 w-2 rounded-[2px]"
                        style={{ background: "rgba(122, 162, 247, 0.45)" }}
                    />{" "}
                    peer có {counts.peerOnly}
                </span>
                <span className="flex items-center gap-1">
                    <span className="h-2 w-2 rounded-[2px]" style={{ background: "#1A1B26" }} />{" "}
                    chưa có {counts.missing}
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

/** OR all peer bitfields into one Uint8Array so each chunk is checked once. */
function mergeBits(peers: Record<string, Uint8Array>): Uint8Array | null {
    const arrays = Object.values(peers);
    if (arrays.length === 0) return null;
    if (arrays.length === 1) return arrays[0];
    let maxLen = 0;
    for (const bits of arrays) {
        if (bits.length > maxLen) maxLen = bits.length;
    }
    const merged = new Uint8Array(maxLen);
    for (const bits of arrays) {
        for (let i = 0; i < bits.length; i += 1) merged[i] |= bits[i];
    }
    return merged;
}
