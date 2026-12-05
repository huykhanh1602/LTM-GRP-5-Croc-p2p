import { formatSpeed } from "../lib/format";
import { useSessionStore } from "../store/session";
import { useTransferStore } from "../store/transfer";

export function StatusBar() {
    const down = useTransferStore((s) => s.global.downBps);
    const up = useTransferStore((s) => s.global.upBps);
    const peers = useTransferStore((s) => s.global.peers);
    const relay = useSessionStore((s) => s.relay);
    const rtt = relay.rttMs;

    return (
        <footer className="flex items-center gap-3 border-t border-line bg-surface px-3 text-tiny text-muted">
            <span className="flex items-center gap-1.5">
                <span
                    className={`h-1.5 w-1.5 rounded-full ${relay.online ? "bg-ok" : "bg-zinc-600"}`}
                    aria-hidden
                />
                <span className="font-mono">{relay.addr}</span>
                {rtt > 0 && <span className="num text-zinc-500">{rtt}ms</span>}
            </span>
            <span className="num">
                <span className="text-zinc-500">↓</span> {formatSpeed(down)}
            </span>
            <span className="num">
                <span className="text-zinc-500">↑</span> {formatSpeed(up)}
            </span>
            <span className="ml-auto num text-zinc-500">{peers} peers</span>
        </footer>
    );
}
