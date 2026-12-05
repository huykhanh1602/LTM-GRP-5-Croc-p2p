import { FolderOpen } from "lucide-react";
import { api } from "../lib/bridge";
import { formatBytes, statusLabel, statusTone } from "../lib/format";
import { useSessionStore } from "../store/session";
import { useTransferStore } from "../store/transfer";
import { useUiStore } from "../store/ui";

function Field({ label, value, mono = false }: { label: string; value: string; mono?: boolean }) {
    return (
        <div className="flex min-w-0 items-baseline gap-2 py-[3px]">
            <span className="w-[86px] shrink-0 text-tiny text-zinc-500">{label}</span>
            <span
                className={`min-w-0 break-all text-tiny text-zinc-300 ${mono ? "font-mono" : ""}`}
                title={value}
            >
                {value || "—"}
            </span>
        </div>
    );
}

export function GeneralTab({ fileID }: { fileID: string }) {
    const meta = useSessionStore((s) => s.files[fileID]);
    const savePath = useTransferStore((s) => s.rows[fileID]?.savePath ?? "");
    const status = useTransferStore((s) => s.rows[fileID]?.status ?? "announced");
    const size = useTransferStore((s) => s.rows[fileID]?.size ?? meta?.size ?? 0);
    const fingerprint = useSessionStore((s) => s.fingerprint);
    const toast = useUiStore((s) => s.toast);

    async function reveal() {
        if (!savePath) {
            toast("Tệp chưa được tải xuống máy này", "error");
            return;
        }
        try {
            await api.openInFolder(savePath);
        } catch {
            toast("Không mở được thư mục", "error");
        }
    }

    return (
        <div className="h-full overflow-y-auto px-3 py-2">
            <div className="flex items-center justify-between">
                <span className={`text-tiny font-medium ${statusTone(status)}`}>
                    {statusLabel(status)}
                </span>
                <button type="button" className="btn" onClick={reveal}>
                    <FolderOpen size={12} strokeWidth={1.5} />
                    Mở thư mục
                </button>
            </div>

            <div className="mt-1">
                <Field label="Đường dẫn lưu" value={savePath} mono />
                <Field label="Dung lượng" value={formatBytes(size)} mono />
                <Field
                    label="Chunk"
                    value={
                        meta
                            ? `${Math.round(meta.chunk_size / 1024)} KiB × ${meta.num_chunks}`
                            : "—"
                    }
                    mono
                />
                <Field label="SHA-256" value={meta?.sha256 ?? ""} mono />
                <Field label="Giao thức" value="QUIC + AES-256-GCM" />
                <Field label="Fingerprint" value={fingerprint} mono />
                <Field label="Owner" value={meta?.owner_id ?? ""} mono />
            </div>
        </div>
    );
}
