import { create } from "zustand";
import type { FileRow, GlobalStats, PeerRow, Snapshot } from "../types";

interface TransferStore {
    seq: number;
    roomID: string;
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
    roomID: "",
    phase: "empty",
    order: [],
    rows: {},
    peers: [],
    peersByFile: {},
    global: emptyGlobal,

    applySnapshot: (snapshot) => {
        const current = get();
        const switchedRoom = Boolean(snapshot.roomID && snapshot.roomID !== current.roomID);
        // Drop out-of-order frames for the same room (Wails events are ordered,
        // but the browser mock or a slow queue could still deliver an older seq).
        if (!switchedRoom && snapshot.seq && snapshot.seq <= current.seq) return;

        const rows: Record<string, FileRow> = {};
        const order: string[] = [];
        for (const row of snapshot.files ?? []) {
            rows[row.fileID] = row;
            order.push(row.fileID);
        }

        const peersByFile: Record<string, PeerRow[]> = {};
        for (const peer of snapshot.peers ?? []) {
            (peersByFile[peer.fileID] ??= []).push(peer);
        }

        set({
            seq: snapshot.seq,
            roomID: snapshot.roomID ?? current.roomID,
            phase: snapshot.phase || "empty",
            rows,
            order,
            peers: snapshot.peers ?? [],
            peersByFile,
            global: snapshot.global ?? emptyGlobal,
        });
    },

    reset: () =>
        set({
            seq: 0,
            roomID: "",
            phase: "empty",
            order: [],
            rows: {},
            peers: [],
            peersByFile: {},
            global: emptyGlobal,
        }),
}));
