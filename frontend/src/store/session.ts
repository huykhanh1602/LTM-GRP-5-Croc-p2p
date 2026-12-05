import { create } from "zustand";
import type { FileMeta, PeerInfo, RelayInfo, RoomState } from "../types";

interface SessionStore {
    phase: string;
    roomID: string;
    code: string;
    selfID: string;
    coordinatorID: string;
    role: string;
    fingerprint: string;
    peersOnline: number;
    peers: Record<string, PeerInfo>;
    files: Record<string, FileMeta>;
    relay: RelayInfo;
    setRoom: (room: RoomState) => void;
    setFile: (meta: FileMeta) => void;
    setRelay: (relay: RelayInfo) => void;
    applyPeerEvent: (event: { type: string; peer: PeerInfo }) => void;
    reset: () => void;
}

const emptyRoom = {
    phase: "empty",
    roomID: "",
    code: "",
    selfID: "",
    coordinatorID: "",
    role: "",
    fingerprint: "",
    peersOnline: 0,
};

export const useSessionStore = create<SessionStore>((set) => ({
    ...emptyRoom,
    peers: {},
    files: {},
    relay: { addr: "croc.schollz.com", online: false, rttMs: 0 },

    setRoom: (room) =>
        set((state) => ({
            phase: room.phase || "empty",
            roomID: room.roomID,
            code: room.code,
            selfID: room.selfID,
            coordinatorID: room.coordinatorID,
            role: room.role,
            fingerprint: room.fingerprint,
            peersOnline: room.peersOnline,
            // Leaving the room must not leave stale files behind.
            files: room.phase === "empty" ? {} : state.files,
            peers: room.phase === "empty" ? {} : state.peers,
        })),

    setFile: (meta) => set((state) => ({ files: { ...state.files, [meta.id]: meta } })),

    setRelay: (relay) => set({ relay }),

    applyPeerEvent: (event) =>
        set((state) => {
            const peers = { ...state.peers };
            if (event.type === "joined") {
                peers[event.peer.id] = event.peer;
            } else {
                delete peers[event.peer.id];
            }
            return { peers, peersOnline: Object.keys(peers).length };
        }),

    reset: () => set({ ...emptyRoom, peers: {}, files: {} }),
}));
