import type {
    ChunkMapEvent,
    FileMeta,
    PeerInfo,
    PickedFile,
    RelayInfo,
    RoomState,
    Snapshot,
} from "../types";

export interface EventMap {
    "session:state": RoomState;
    "peer:event": { type: string; peer: PeerInfo };
    "file:announce": FileMeta;
    "swarm:progress": Snapshot;
    "swarm:chunkmap": ChunkMapEvent;
    "transfer:done": { fileID: string; path: string; sha256: string };
    "transfer:error": { fileID: string; message: string };
    "transfer:cancelled": { fileID: string };
    "relay:status": RelayInfo;
}

type Listener<K extends keyof EventMap> = (payload: EventMap[K]) => void;

interface GoApp {
    GenerateRoomCode(): Promise<string>;
    CreateRoom(code: string): Promise<RoomState>;
    JoinRoom(code: string, secret: string): Promise<RoomState>;
    LeaveRoom(): Promise<void>;
    RoomStateNow(): Promise<RoomState>;
    PickFiles(): Promise<PickedFile[]>;
    PickSaveDir(): Promise<string>;
    ShareFiles(paths: string[]): Promise<FileMeta[]>;
    ListFiles(): Promise<FileMeta[]>;
    ListPeers(): Promise<PeerInfo[]>;
    GetSwarmSnapshot(): Promise<Snapshot>;
    StartDownload(fileID: string, saveDir: string): Promise<string>;
    PauseDownload(fileID: string): Promise<void>;
    CancelDownload(fileID: string): Promise<void>;
    RemoveTransfer(fileID: string): Promise<void>;
    WatchChunks(fileID: string): Promise<void>;
    UnwatchChunks(): Promise<void>;
    GetRelayInfo(): Promise<RelayInfo>;
    OpenInFolder(path: string): Promise<void>;
    CopyText(text: string): Promise<void>;
}

function goApp(): GoApp | undefined {
    return (window as unknown as { go?: { main?: { App?: GoApp } } }).go?.main?.App;
}

export function isDesktop(): boolean {
    return Boolean(goApp());
}

async function invoke<K extends keyof GoApp>(
    method: K,
    ...args: Parameters<GoApp[K]>
): Promise<Awaited<ReturnType<GoApp[K]>>> {
    const app = goApp();
    if (!app) throw new Error("Wails backend chưa sẵn sàng");
    const fn = app[method] as (...a: unknown[]) => Promise<unknown>;
    return (await fn(...args)) as Awaited<ReturnType<GoApp[K]>>;
}

export const api = {
    generateRoomCode: (): Promise<string> => backendOrMock("GenerateRoomCode"),
    createRoom: (code: string): Promise<RoomState> => backendOrMock("CreateRoom", code),
    joinRoom: (code: string, secret: string): Promise<RoomState> =>
        backendOrMock("JoinRoom", code, secret),
    leaveRoom: (): Promise<void> => backendOrMock("LeaveRoom"),
    roomStateNow: (): Promise<RoomState> => backendOrMock("RoomStateNow"),
    pickFiles: (): Promise<PickedFile[]> => backendOrMock("PickFiles"),
    pickSaveDir: (): Promise<string> => backendOrMock("PickSaveDir"),
    shareFiles: (paths: string[]): Promise<FileMeta[]> => backendOrMock("ShareFiles", paths),
    listFiles: (): Promise<FileMeta[]> => backendOrMock("ListFiles"),
    listPeers: (): Promise<PeerInfo[]> => backendOrMock("ListPeers"),
    getSnapshot: (): Promise<Snapshot> => backendOrMock("GetSwarmSnapshot"),
    startDownload: (fileID: string, saveDir: string): Promise<string> =>
        backendOrMock("StartDownload", fileID, saveDir),
    pauseDownload: (fileID: string): Promise<void> => backendOrMock("PauseDownload", fileID),
    cancelDownload: (fileID: string): Promise<void> => backendOrMock("CancelDownload", fileID),
    removeTransfer: (fileID: string): Promise<void> => backendOrMock("RemoveTransfer", fileID),
    watchChunks: (fileID: string): Promise<void> => backendOrMock("WatchChunks", fileID),
    unwatchChunks: (): Promise<void> => backendOrMock("UnwatchChunks"),
    relayInfo: (): Promise<RelayInfo> => backendOrMock("GetRelayInfo"),
    openInFolder: (path: string): Promise<void> => backendOrMock("OpenInFolder", path),
    copyText: (text: string): Promise<void> => backendOrMock("CopyText", text),
};

function backendOrMock<K extends keyof GoApp>(
    method: K,
    ...args: Parameters<GoApp[K]>
): Promise<Awaited<ReturnType<GoApp[K]>>> {
    if (!isDesktop()) {
        return mockCall(method, args) as Promise<Awaited<ReturnType<GoApp[K]>>>;
    }
    return invoke(method, ...args);
}

export function subscribe<K extends keyof EventMap>(name: K, handler: Listener<K>): () => void {
    const rt = (
        window as unknown as {
            runtime?: {
                EventsOn: (n: string, cb: (payload: unknown) => void) => void | (() => void);
                EventsOff: (n: string) => void;
            };
        }
    ).runtime;
    if (rt && typeof rt.EventsOn === "function") {
        const cb = (payload: unknown) => handler(payload as EventMap[K]);
        const off = rt.EventsOn(name, cb);
        // Wails' EventsOn returns its own unsubscribe closure; EventsOff only
        // takes event names, so prefer the closure when it exists.
        return typeof off === "function" ? off : () => rt.EventsOff(name);
    }
    return mockSubscribe(name, handler);
}

// ---------------------------------------------------------------------------
// Browser preview backend
// ---------------------------------------------------------------------------
// When the UI runs in a plain browser (`npm run dev` without Wails) the Go
// bindings do not exist. This mock keeps the layout explorable with a live
// demo transfer; it is never used inside the Wails window.

type AnyHandler = (payload: unknown) => void;

const mockHandlers = new Map<string, Set<AnyHandler>>();
const mock: {
    room: RoomState;
    files: Map<string, FileMeta>;
    progress: Map<string, { done: number; status: string; downBps: number }>;
    timer: number | null;
    seq: number;
} = {
    room: {
        roomID: "",
        code: "",
        selfID: "",
        coordinatorID: "",
        role: "",
        fingerprint: "",
        peersOnline: 0,
        phase: "empty",
    },
    files: new Map(),
    progress: new Map(),
    timer: null,
    seq: 0,
};

function mockEmit<K extends keyof EventMap>(name: K, payload: EventMap[K]): void {
    mockHandlers.get(name)?.forEach((handler) => handler(payload));
}

function mockSubscribe<K extends keyof EventMap>(name: K, handler: Listener<K>): () => void {
    const set = mockHandlers.get(name) ?? new Set<AnyHandler>();
    set.add(handler as AnyHandler);
    mockHandlers.set(name, set);
    return () => set.delete(handler as AnyHandler);
}

const MOCK_PEERS = ["a91f3c0277b1", "7d208be1c4d2", "c4e801af5f93", "2b6fd472aa01"];

function mockChunkBytes(idx: number, total: number): string {
    const words = new Uint8Array(8 + Math.ceil(total / 64) * 8);
    new DataView(words.buffer).setBigUint64(0, BigInt(total), true);
    for (let i = 0; i < total; i += 1) {
        if (i <= idx) words[8 + (i >> 3)] |= 1 << (i & 7);
    }
    let binary = "";
    words.forEach((b) => {
        binary += String.fromCharCode(b);
    });
    return btoa(binary);
}

function mockSnapshot(): Snapshot {
    mock.seq += 1;
    const files = [...mock.files.values()].map((meta) => {
        const p = mock.progress.get(meta.id) ?? { done: meta.size, status: "seeding", downBps: 0 };
        return {
            fileID: meta.id,
            name: meta.name,
            size: meta.size,
            chunkSize: meta.chunk_size,
            totalChunks: meta.num_chunks,
            ownedChunks: Math.floor((p.done / Math.max(1, meta.size)) * meta.num_chunks),
            bytesDone: p.done,
            status: (meta.num_chunks > 0 && p.done >= meta.size
                ? "seeding"
                : p.status) as Snapshot["files"][number]["status"],
            sha256: meta.sha256,
            savePath: "",
            error: "",
            peers: 4,
            seeds: 2,
            downBps: p.downBps,
            upBps: 524288,
            etaSeconds: p.downBps > 0 ? Math.round((meta.size - p.done) / p.downBps) : -1,
        };
    });
    const peers = files.flatMap((file, fi) =>
        MOCK_PEERS.map((peerID, pi) => ({
            fileID: file.fileID,
            peerID,
            name: `peer-${pi + 1}`,
            role: pi === 0 ? "Coordinator" : pi < 2 ? "Seeder" : "Leecher",
            addr: "192.168.1." + (10 + pi),
            status: "connected",
            owned: pi < 2 ? file.totalChunks : Math.floor(file.totalChunks * (fi + 1) * 0.17),
            total: file.totalChunks,
            downBps: 300000 + pi * 120000,
            upBps: pi === 0 ? 0 : 90000,
            failReason: "",
        })),
    );
    return {
        seq: mock.seq,
        phase: mock.room.phase,
        files,
        peers,
        global: {
            downBps: files.reduce((acc, f) => acc + f.downBps, 0),
            upBps: files.reduce((acc, f) => acc + f.upBps, 0),
            peers: MOCK_PEERS.length,
        },
    };
}

function mockStartClock(): void {
    if (mock.timer !== null) return;
    mock.timer = window.setInterval(() => {
        mock.progress.forEach((p, id) => {
            if (p.status !== "downloading") return;
            const meta = mock.files.get(id);
            if (!meta) return;
            p.downBps = 1_800_000 + Math.round(Math.random() * 900_000);
            p.done = Math.min(meta.size, p.done + p.downBps * 0.15);
            if (p.done >= meta.size) p.status = "seeding";
        });
        if (mock.room.phase !== "empty") mockEmit("swarm:progress", mockSnapshot());
    }, 150);
}

function mockCall<K extends keyof GoApp>(method: K, args: unknown[]): Promise<unknown> {
    const code = String(args[0] ?? "");
    switch (method) {
        case "GenerateRoomCode":
            return Promise.resolve("K7QX2M9AE4");
        case "CreateRoom":
        case "JoinRoom": {
            const roomCode = code || "K7QX2M9AE4";
            mockStartClock();
            mock.room = {
                roomID: `croc-${roomCode.toLowerCase()}`,
                code: roomCode,
                selfID: "f03a55c9e1d4",
                coordinatorID: MOCK_PEERS[0],
                role: method === "CreateRoom" ? "Coordinator" : "Peer",
                fingerprint: "9c1d4b7e02f3a8c5",
                peersOnline: MOCK_PEERS.length,
                phase: "room-open",
            };
            if (mock.files.size === 0) {
                const demo: FileMeta = {
                    id: "demo-1",
                    name: "dataset-01.bin",
                    size: 512 * 1024 * 1024,
                    chunk_size: 512 * 1024,
                    num_chunks: 1024,
                    sha256: "4f3a9c1d4b7e02f3a8c59d0e6b12c7d9a8e1f4b6c2d3e5f7a9b0c1d2e3f4a5b6",
                    owner_id: MOCK_PEERS[0],
                    created_at: new Date().toISOString(),
                };
                const seed: FileMeta = {
                    id: "demo-2",
                    name: "design-kit.zip",
                    size: 320 * 1024 * 1024,
                    chunk_size: 512 * 1024,
                    num_chunks: 640,
                    sha256: "9a8e1f4b6c2d3e5f7a9b0c1d2e3f4a5b64f3a9c1d4b7e02f3a8c59d0e6b12c7d",
                    owner_id: mock.room.selfID,
                    created_at: new Date().toISOString(),
                };
                mock.files.set(demo.id, demo);
                mock.files.set(seed.id, seed);
                mock.progress.set(demo.id, {
                    done: demo.size * 0.31,
                    status: "downloading",
                    downBps: 2_200_000,
                });
                mock.progress.set(seed.id, { done: seed.size, status: "seeding", downBps: 0 });
                mockEmit("file:announce", demo);
                mockEmit("file:announce", seed);
                mockEmit("swarm:progress", mockSnapshot());
            }
            mockEmit("session:state", mock.room);
            return Promise.resolve(mock.room);
        }
        case "RoomStateNow":
            return Promise.resolve(mock.room);
        case "GetSwarmSnapshot":
            return Promise.resolve(mockSnapshot());
        case "ListFiles":
            return Promise.resolve([...mock.files.values()]);
        case "ListPeers":
            return Promise.resolve([]);
        case "PickFiles": {
            const picked: PickedFile[] = [
                { path: "C:/demo/report.pdf", name: "report.pdf", size: 12_400_000 },
            ];
            return Promise.resolve(picked);
        }
        case "PickSaveDir":
            return Promise.resolve("C:/Users/demo/Downloads");
        case "ShareFiles": {
            const out: FileMeta[] = [];
            (args[0] as string[]).forEach((path, i) => {
                const name = path.split(/[\\/]/).pop() ?? `file-${i}`;
                const meta: FileMeta = {
                    id: `share-${Date.now()}-${i}`,
                    name,
                    size: 8 * 1024 * 1024,
                    chunk_size: 512 * 1024,
                    num_chunks: 16,
                    sha256: "b".repeat(64),
                    owner_id: mock.room.selfID,
                    created_at: new Date().toISOString(),
                };
                mock.files.set(meta.id, meta);
                mock.progress.set(meta.id, { done: meta.size, status: "seeding", downBps: 0 });
                mockEmit("file:announce", meta);
                out.push(meta);
            });
            mockEmit("swarm:progress", mockSnapshot());
            return Promise.resolve(out);
        }
        case "StartDownload": {
            const meta = mock.files.get(code);
            if (meta)
                mock.progress.set(meta.id, { done: 0, status: "downloading", downBps: 1_900_000 });
            return Promise.resolve(code);
        }
        case "PauseDownload": {
            const p = mock.progress.get(code);
            if (p) p.status = "paused";
            mockEmit("swarm:progress", mockSnapshot());
            return Promise.resolve();
        }
        case "CancelDownload":
        case "RemoveTransfer": {
            mock.files.delete(code);
            mock.progress.delete(code);
            mockEmit("swarm:progress", mockSnapshot());
            return Promise.resolve();
        }
        case "WatchChunks": {
            const meta = mock.files.get(code);
            if (!meta) return Promise.resolve();
            const p = mock.progress.get(code);
            const owned = Math.floor(((p?.done ?? 0) / Math.max(1, meta.size)) * meta.num_chunks);
            const emitMap = () => {
                mockEmit("swarm:chunkmap", {
                    seq: ++mock.seq,
                    fileID: code,
                    total: meta.num_chunks,
                    chunkSize: meta.chunk_size,
                    selfBits: mockChunkBytes(owned, meta.num_chunks),
                    peers: MOCK_PEERS.map((peerID, i) => ({
                        peerID,
                        bits: mockChunkBytes(
                            Math.min(
                                meta.num_chunks - 1,
                                Math.floor(meta.num_chunks * (i < 2 ? 1 : 0.5)),
                            ),
                            meta.num_chunks,
                        ),
                    })),
                });
            };
            emitMap();
            return Promise.resolve();
        }
        case "LeaveRoom":
            mock.room = {
                roomID: "",
                code: "",
                selfID: "",
                coordinatorID: "",
                role: "",
                fingerprint: "",
                peersOnline: 0,
                phase: "empty",
            };
            mockEmit("session:state", mock.room);
            return Promise.resolve();
        case "GetRelayInfo":
            return Promise.resolve({ addr: "croc.schollz.com", online: true, rttMs: 38 });
        case "CopyText":
            return navigator.clipboard?.writeText(String(args[0] ?? "")).catch(() => undefined);
        default:
            return Promise.resolve(undefined);
    }
}
