import { create } from "zustand";
import type { DialogKind, FilterKey, InspectorTab } from "../types";

export interface Toast {
    id: number;
    message: string;
    tone: "info" | "success" | "error";
}

interface UiStore {
    activeFilter: FilterKey;
    selectedFileID: string;
    inspectorTab: InspectorTab;
    dialog: DialogKind;
    busy: boolean;
    saveDir: string;
    toasts: Toast[];
    setFilter: (filter: FilterKey) => void;
    selectFile: (fileID: string) => void;
    setInspectorTab: (tab: InspectorTab) => void;
    openDialog: (dialog: DialogKind) => void;
    setBusy: (busy: boolean) => void;
    setSaveDir: (dir: string) => void;
    toast: (message: string, tone?: Toast["tone"]) => void;
    dismissToast: (id: number) => void;
}

let toastId = 0;

export const useUiStore = create<UiStore>((set, get) => ({
    activeFilter: "all",
    selectedFileID: "",
    inspectorTab: "peers",
    dialog: null,
    busy: false,
    saveDir: "",
    toasts: [],

    setFilter: (filter) => set({ activeFilter: filter }),
    selectFile: (fileID) => set({ selectedFileID: fileID }),
    setInspectorTab: (tab) => set({ inspectorTab: tab }),
    openDialog: (dialog) => set({ dialog }),
    setBusy: (busy) => set({ busy }),
    setSaveDir: (dir) => set({ saveDir: dir }),

    toast: (message, tone = "info") => {
        const id = ++toastId;
        set({ toasts: [...get().toasts, { id, message, tone }] });
        window.setTimeout(() => {
            set({ toasts: get().toasts.filter((t) => t.id !== id) });
        }, 3800);
    },

    dismissToast: (id) => set({ toasts: get().toasts.filter((t) => t.id !== id) }),
}));
