const KIB = 1024;
const MIB = 1024 * 1024;
const GIB = 1024 * 1024 * 1024;

export function formatBytes(bytes: number): string {
    if (!Number.isFinite(bytes) || bytes <= 0) return "0 B";
    if (bytes >= GIB) return `${(bytes / GIB).toFixed(2)} GB`;
    if (bytes >= MIB) return `${(bytes / MIB).toFixed(1)} MB`;
    if (bytes >= KIB) return `${(bytes / KIB).toFixed(1)} KB`;
    return `${Math.round(bytes)} B`;
}

export function formatSpeed(bps: number): string {
    if (!Number.isFinite(bps) || bps <= 0) return "—";
    if (bps >= MIB) return `${(bps / MIB).toFixed(1)} MB/s`;
    if (bps >= KIB) return `${(bps / KIB).toFixed(0)} KB/s`;
    return `${Math.round(bps)} B/s`;
}

export function formatEta(seconds: number): string {
    if (!Number.isFinite(seconds) || seconds < 0) return "—";
    if (seconds < 60) return `${Math.round(seconds)}s`;
    const m = Math.floor(seconds / 60);
    const s = Math.round(seconds % 60);
    if (m < 60) return `${m}m ${String(s).padStart(2, "0")}s`;
    const h = Math.floor(m / 60);
    return `${h}h ${String(m % 60).padStart(2, "0")}m`;
}

export function percent(part: number, total: number): number {
    if (!total) return 0;
    return Math.max(0, Math.min(100, (part / total) * 100));
}

export function shortId(id: string): string {
    if (!id) return "—";
    if (id.length <= 9) return id;
    return `${id.slice(0, 4)}…${id.slice(-4)}`;
}

export function groupCode(code: string): string {
    const clean = code.replace(/[^A-Za-z0-9]/g, "").toUpperCase();
    return clean.replace(/(.{5})/g, "$1 ").trim();
}

export function statusLabel(status: string): string {
    switch (status) {
        case "downloading":
            return "Đang tải";
        case "paused":
            return "Tạm dừng";
        case "seeding":
            return "Đang phát";
        case "announced":
            return "Đã công bố";
        case "completed":
            return "Hoàn tất";
        case "error":
            return "Lỗi";
        default:
            return status;
    }
}

export function statusTone(status: string): string {
    switch (status) {
        case "downloading":
        case "transferring":
            return "text-accent";
        case "seeding":
        case "completed":
            return "text-ok";
        case "error":
            return "text-danger";
        case "paused":
            return "text-warn";
        default:
            return "text-muted";
    }
}
