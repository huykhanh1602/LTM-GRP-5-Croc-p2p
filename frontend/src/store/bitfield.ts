import { create } from "zustand";
import type { ChunkMapEvent } from "../types";

interface BitfieldStore {
    seq: number;
    fileID: string;
    total: number;
    chunkSize: number;
    /** Raw words of bitset.MarshalBinary with the 8-byte length header removed. */
    selfBits: Uint8Array | null;
    peers: Record<string, Uint8Array>;
    applyMap: (event: ChunkMapEvent) => void;
    reset: () => void;
}

function decodeBits(base64: string): Uint8Array | null {
    if (!base64) return null;
    const binary = atob(base64);
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i += 1) bytes[i] = binary.charCodeAt(i);
    // First 8 bytes are the bit count (uint64 LE); the rest are the words.
    return bytes.length > 8 ? bytes.subarray(8) : null;
}

export const useBitfieldStore = create<BitfieldStore>((set, get) => ({
    seq: 0,
    fileID: "",
    total: 0,
    chunkSize: 0,
    selfBits: null,
    peers: {},

    applyMap: (event) => {
        if (event.seq && event.seq <= get().seq) return;
        const peers: Record<string, Uint8Array> = {};
        for (const peer of event.peers) {
            const bits = decodeBits(peer.bits);
            if (bits) peers[peer.peerID] = bits;
        }
        set({
            seq: event.seq,
            fileID: event.fileID,
            total: event.total,
            chunkSize: event.chunkSize,
            selfBits: decodeBits(event.selfBits),
            peers,
        });
    },

    reset: () => set({ seq: 0, fileID: "", total: 0, chunkSize: 0, selfBits: null, peers: {} }),
}));

export function bitSet(words: Uint8Array | null, index: number): boolean {
    if (!words) return false;
    const byte = words[index >> 3];
    if (byte === undefined) return false;
    return (byte & (1 << (index & 7))) !== 0;
}
