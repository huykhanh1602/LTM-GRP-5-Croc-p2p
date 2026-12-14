import { useEffect } from "react";
import { AppShell } from "./components/AppShell";
import { api, subscribe } from "./lib/bridge";
import { useBitfieldStore } from "./store/bitfield";
import { useSessionStore } from "./store/session";
import { useTransferStore } from "./store/transfer";
import { useUiStore } from "./store/ui";

export default function App() {
    useEffect(() => {
        const session = useSessionStore.getState();
        const off = [
            subscribe("rooms:list", (rooms) => {
                useSessionStore.getState().setRooms(rooms);
            }),
            subscribe("session:state", (room) => {
                const prevRoomID = useSessionStore.getState().roomID;
                useSessionStore.getState().setRoom(room);
                if (room.phase === "empty" || room.roomID !== prevRoomID) {
                    useTransferStore.getState().reset();
                    useBitfieldStore.getState().reset();
                    useUiStore.getState().selectFile("");
                }
            }),
            subscribe("file:announce", (meta) => useSessionStore.getState().setFile(meta)),
            subscribe("peer:event", (event) => useSessionStore.getState().applyPeerEvent(event)),
            subscribe("swarm:progress", (snapshot) =>
                useTransferStore.getState().applySnapshot(snapshot),
            ),
            subscribe("swarm:chunkmap", (map) => useBitfieldStore.getState().applyMap(map)),
            subscribe("relay:status", (relay) => useSessionStore.getState().setRelay(relay)),
            subscribe("transfer:done", (event) =>
                useUiStore.getState().toast(`Đã tải xong ${event.path}`, "success"),
            ),
            subscribe("transfer:error", (event) =>
                useUiStore.getState().toast(event.message, "error"),
            ),
            subscribe("transfer:cancelled", () => useUiStore.getState().toast("Đã hủy tiến trình")),
        ];

        (async () => {
            try {
                const [room, rooms, snapshot, relay, files] = await Promise.all([
                    api.roomStateNow(),
                    api.listRooms(),
                    api.getSnapshot(),
                    api.relayInfo(),
                    api.listFiles(),
                ]);
                session.setRooms(rooms);
                session.setRoom(room);
                session.setRelay(relay);
                if (snapshot.files?.length) useTransferStore.getState().applySnapshot(snapshot);
                session.setFiles(files ?? []);
            } catch {
                // A browser preview or a backend that is still starting: the mock
                // backend seeds its own demo state on the first room action.
            }
        })();

        // Keep a valid selection whenever the file list changes.
        const unsubSelection = useTransferStore.subscribe((state) => {
            const selected = useUiStore.getState().selectedFileID;
            if (state.order.length === 0) {
                if (selected) useUiStore.getState().selectFile("");
                return;
            }
            if (!selected || !state.rows[selected]) {
                useUiStore.getState().selectFile(state.order[0]);
            }
        });

        return () => {
            off.forEach((unsubscribe) => unsubscribe());
            unsubSelection();
        };
    }, []);

    return <AppShell />;
}
