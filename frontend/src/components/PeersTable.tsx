import { memo } from "react";
import { formatSpeed, percent, shortId } from "../lib/format";
import { useSessionStore } from "../store/session";
import { useTransferStore } from "../store/transfer";
import type { PeerRow } from "../types";

const COLUMNS =
    "grid grid-cols-[minmax(0,1fr)_92px_64px_minmax(0,120px)_76px_76px_90px] items-center gap-2";

export function PeersTable({ fileID }: { fileID: string }) {
    const peers = useTransferStore((s) => s.peersByFile[fileID]);
    const selfID = useSessionStore((s) => s.selfID);

    return (
        <div className="flex h-full min-h-0 flex-col">
            <div className={`${COLUMNS} shrink-0 border-b border-line/70 px-3 py-1`}>
                <span className="col-head">Peer ID</span>
                <span className="col-head">Vai trò</span>
                <span className="col-head text-right">Đã có</span>
                <span className="col-head">Tiến trình</span>
                <span className="col-head text-right">↓ Down</span>
                <span className="col-head text-right">↑ Up</span>
                <span className="col-head">Trạng thái</span>
            </div>
            <div className="min-h-0 flex-1 overflow-y-auto">
                {!peers || peers.length === 0 ? (
                    <div className="flex h-full items-center justify-center text-tiny text-zinc-600">
                        Chưa có peer nào giữ tệp này
                    </div>
                ) : (
                    peers.map((peer) => (
                        <PeerLine
                            key={`${peer.fileID}:${peer.peerID}`}
                            peer={peer}
                            self={peer.peerID === selfID}
                        />
                    ))
                )}
            </div>
        </div>
    );
}

const PeerLine = memo(function PeerLine({ peer, self }: { peer: PeerRow; self: boolean }) {
    const p = percent(peer.owned, peer.total || 1);
    return (
        <div className={`${COLUMNS} border-b border-line/40 px-3 py-[6px] text-tiny`}>
            <div className="flex min-w-0 items-center gap-1.5">
                <span
                    className={`truncate font-mono ${self ? "text-accent" : "text-zinc-300"}`}
                    title={peer.peerID}
                >
                    {self ? "Bạn" : shortId(peer.peerID)}
                </span>
                {peer.addr && (
                    <span className="truncate font-mono text-[10px] text-zinc-600">
                        {peer.addr}
                    </span>
                )}
            </div>
            <span
                className={
                    peer.role === "Coordinator"
                        ? "text-accent"
                        : peer.role === "Seeder"
                          ? "text-ok"
                          : "text-muted"
                }
            >
                {peer.role}
            </span>
            <span className="num text-right text-zinc-400">
                {peer.owned}/{peer.total}
            </span>
            <div className="flex items-center gap-1.5">
                <span className="relative h-1 flex-1 overflow-hidden rounded-full bg-zinc-800">
                    <span
                        className="absolute inset-0 origin-left rounded-full bg-ok/70"
                        style={{
                            transform: `scaleX(${(p / 100).toFixed(4)})`,
                            transition: "transform 150ms linear",
                        }}
                    />
                </span>
                <span className="num w-8 shrink-0 text-right text-[10px] text-zinc-500">
                    {p.toFixed(0)}%
                </span>
            </div>
            <span className="num text-right text-zinc-300">{formatSpeed(peer.downBps)}</span>
            <span className="num text-right text-zinc-400">{formatSpeed(peer.upBps)}</span>
            <span
                className={
                    peer.failReason
                        ? "text-danger"
                        : peer.status === "offline"
                          ? "text-warn"
                          : "text-muted"
                }
            >
                {peer.failReason || (peer.status === "offline" ? "offline" : "connected")}
            </span>
        </div>
    );
});
