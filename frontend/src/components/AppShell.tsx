import type { ReactNode } from "react";
import { Toaster } from "./Toaster";
import { Inspector } from "./Inspector";
import { Sidebar } from "./Sidebar";
import { StatusBar } from "./StatusBar";
import { TopToolbar } from "./TopToolbar";
import { TransferTable } from "./TransferTable";

export function AppShell() {
    return (
        <div
            className="grid h-full grid-rows-[44px_minmax(0,1fr)_26px] bg-app"
            data-testid="app-shell"
        >
            <TopToolbar />
            <div className="grid min-h-0 grid-cols-[190px_minmax(0,1fr)]">
                <Sidebar />
                <main className="grid min-h-0 grid-rows-[minmax(0,55fr)_minmax(0,45fr)]">
                    <TransferTable />
                    <Inspector />
                </main>
            </div>
            <StatusBar />
            <Toaster />
        </div>
    );
}

export function SectionLabel({ children, right }: { children: ReactNode; right?: ReactNode }) {
    return (
        <div className="flex items-center justify-between px-3 pb-1 pt-2 text-tiny font-medium text-muted">
            <span>{children}</span>
            {right}
        </div>
    );
}
