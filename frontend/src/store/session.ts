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
    rooms: RoomState[];
    peers: Record<string, PeerInfo>;
    files: Record<string, FileMeta>;
    relay: RelayInfo;
    setRoom: (room: RoomState) => void;
    setRooms: (rooms: RoomState[]) => void;
    setFile: (meta: FileMeta) => void;
    setFiles: (metas: FileMeta[]) => void;
    setRelay: (relay: RelayInfo) => void;
    applyPeerEvent: (event: { roomID?: string; type: string; peer: PeerInfo }) => void;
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
    rooms: [],
    peers: {},
    files: {},
    relay: { addr: "croc.schollz.com", online: false, rttMs: 0 },

    setRoom: (room) =>
        set((state) => {
            const switched = room.roomID !== state.roomID || room.phase === "empty";
            return {
                phase: room.phase || "empty",
                roomID: room.roomID,
                code: room.code,
                selfID: room.selfID,
                coordinatorID: room.coordinatorID,
                role: room.role,
                fingerprint: room.fingerprint,
                peersOnline: room.peersOnline,
                // Leaving or switching rooms must not leave stale files/peers behind.
                files: switched ? {} : state.files,
                peers: switched ? {} : state.peers,
            };
        }),

    setRooms: (rooms) => set({ rooms: rooms ?? [] }),

    setFile: (meta) => set((state) => ({ files: { ...state.files, [meta.id]: meta } })),

    setFiles: (metas) => {
        const files: Record<string, FileMeta> = {};
        for (const meta of metas ?? []) {
            files[meta.id] = meta;
        }
        set({ files });
    },

    setRelay: (relay) => set({ relay }),

    applyPeerEvent: (event) =>
        set((state) => {
            if (event.roomID && event.roomID !== state.roomID) return state;
            const peers = { ...state.peers };
            if (event.type === "joined") {
                peers[event.peer.id] = event.peer;
            } else {
                delete peers[event.peer.id];
            }
            return { peers, peersOnline: Object.keys(peers).length };
        }),

    reset: () => set({ ...emptyRoom, rooms: [], peers: {}, files: {} }),
}));
