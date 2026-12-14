// Wire types shared with desktop/app.go. Field names match the Go JSON tags.

export type FileStatus = "announced" | "downloading" | "paused" | "seeding" | "completed" | "error";

export interface RoomState {
    roomID: string;
    code: string;
    selfID: string;
    coordinatorID: string;
    role: string;
    fingerprint: string;
    peersOnline: number;
    phase: string;
}

export interface PeerInfo {
    id: string;
    name: string;
    addr?: string;
    local_addr?: string;
    nat_type?: number;
    join_order: number;
    coordinator: boolean;
    status: string;
    joined_at: string;
    last_seen: string;
}

export interface FileMeta {
    id: string;
    name: string;
    size: number;
    chunk_size: number;
    num_chunks: number;
    sha256: string;
    owner_id: string;
    created_at: string;
}

export interface FileRow {
    fileID: string;
    name: string;
    size: number;
    chunkSize: number;
    totalChunks: number;
    ownedChunks: number;
    bytesDone: number;
    status: FileStatus;
    sha256: string;
    savePath: string;
    error: string;
    peers: number;
    seeds: number;
    downBps: number;
    upBps: number;
    etaSeconds: number;
}

export interface PeerRow {
    fileID: string;
    peerID: string;
    name: string;
    role: string;
    addr: string;
    status: string;
    owned: number;
    total: number;
    downBps: number;
    upBps: number;
    failReason: string;
}

export interface GlobalStats {
    downBps: number;
    upBps: number;
    peers: number;
}

export interface Snapshot {
    seq: number;
    roomID?: string;
    phase: string;
    files: FileRow[];
    peers: PeerRow[];
    global: GlobalStats;
}

export interface ChunkMapEvent {
    seq: number;
    roomID?: string;
    fileID: string;
    total: number;
    chunkSize: number;
    /** base64 of bitset.MarshalBinary (8-byte length prefix + 64-bit LE words) */
    selfBits: string;
    peers: { peerID: string; bits: string }[];
}

export interface PickedFile {
    path: string;
    name: string;
    size: number;
}

export interface RelayInfo {
    addr: string;
    online: boolean;
    rttMs: number;
}

export type FilterKey = "all" | "downloading" | "seeding" | "completed" | "error";
export type InspectorTab = "peers" | "chunks" | "general";
export type DialogKind = "create" | "join" | null;
