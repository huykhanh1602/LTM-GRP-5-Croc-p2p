/** @type {import('tailwindcss').Config} */
export default {
    content: ["./index.html", "./src/**/*.{ts,tsx}"],
    theme: {
        extend: {
            colors: {
                // Tokyo Night palette on the same near-black shell.
                app: "#09090B",
                surface: "#0F0F12",
                panel: "#161821",
                line: "#232433",
                hover: "#161821",
                ink: "#C0CAF5",
                muted: "#787C99",
                subtle: "#565F89",
                accent: "#7AA2F7",
                active: "#7AA2F7",
                ok: "#9ECE6A",
                danger: "#F7768E",
                warn: "#E0AF68",
                // Re-map the neutral zinc ramp the components already use so
                // every border/scrollbar/label lands on Tokyo Night greys.
                zinc: {
                    50: "#C0CAF5",
                    100: "#C0CAF5",
                    200: "#A9B1D6",
                    300: "#C0CAF5",
                    400: "#787C99",
                    500: "#787C99",
                    600: "#565F89",
                    700: "#3B4261",
                    800: "#1F2335",
                    900: "#161821",
                    950: "#09090B",
                },
            },
            fontFamily: {
                sans: ["Geist", "Plus Jakarta Sans", "system-ui", "sans-serif"],
                mono: ["Geist Mono", "JetBrains Mono", "ui-monospace", "monospace"],
            },
            borderRadius: {
                DEFAULT: "4px",
            },
            transitionTimingFunction: {
                natural: "cubic-bezier(0.22, 1, 0.36, 1)",
            },
            fontSize: {
                table: ["12.5px", { lineHeight: "16px" }],
                tiny: ["11px", { lineHeight: "14px" }],
            },
        },
    },
    plugins: [],
};
