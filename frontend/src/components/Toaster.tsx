import { X } from "lucide-react";
import { useUiStore } from "../store/ui";

const TONE = {
    info: "border-line text-zinc-300",
    success: "border-ok/40 text-ok",
    error: "border-danger/40 text-danger",
};

export function Toaster() {
    const toasts = useUiStore((s) => s.toasts);
    const dismiss = useUiStore((s) => s.dismissToast);

    if (toasts.length === 0) return null;

    return (
        <div className="pointer-events-none fixed bottom-8 right-3 z-50 flex w-[300px] flex-col gap-1.5">
            {toasts.map((toast) => (
                <div
                    key={toast.id}
                    className={`appear pointer-events-auto flex items-start gap-2 rounded-md border bg-panel px-2.5 py-2 text-tiny ${TONE[toast.tone]}`}
                >
                    <span className="flex-1 leading-4">{toast.message}</span>
                    <button
                        type="button"
                        onClick={() => dismiss(toast.id)}
                        className="rounded p-0.5 text-muted transition-colors duration-150 hover:bg-hover hover:text-ink"
                        aria-label="Đóng thông báo"
                    >
                        <X size={12} strokeWidth={1.75} />
                    </button>
                </div>
            ))}
        </div>
    );
}
