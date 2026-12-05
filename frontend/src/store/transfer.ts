import { create } from "zustand";
import type { FileRow, GlobalStats, PeerRow, Snapshot } from "../types";

interface TransferStore {
    seq: number;
    phase: string;
    order: string[];
    rows: Record<string, FileRow>;
    peers: PeerRow[];
    peersByFile: Record<string, PeerRow[]>;
    global: GlobalStats;
    applySnapshot: (snapshot: Snapshot) => void;
    reset: () => void;
}

const emptyGlobal: GlobalStats = { downBps: 0, upBps: 0, peers: 0 };

export const useTransferStore = create<TransferStore>((set, get) => ({
    seq: 0,
    phase: "empty",
    order: [],
    rows: {},
    peers: [],
    peersByFile: {},
    global: emptyGlobal,

    applySnapshot: (snapshot) => {
        // Drop out-of-order frames (Wails events are ordered, but the browser mock
        // and a slow event queue could still deliver an older sequence last).
        if (snapshot.seq && snapshot.seq <= get().seq) return;

        const rows: Record<string, FileRow> = {};
        const order: string[] = [];
        for (const row of snapshot.files) {
            rows[row.fileID] = row;
            order.push(row.fileID);
        }

        const peersByFile: Record<string, PeerRow[]> = {};
        for (const peer of snapshot.peers) {
            (peersByFile[peer.fileID] ??= []).push(peer);
        }

        set({
            seq: snapshot.seq,
            phase: snapshot.phase,
            rows,
            order,
            peers: snapshot.peers,
            peersByFile,
            global: snapshot.global,
        });
    },

    reset: () =>
        set({
            seq: 0,
            phase: "empty",
            order: [],
            rows: {},
            peers: [],
            peersByFile: {},
            global: emptyGlobal,
        }),
}));
