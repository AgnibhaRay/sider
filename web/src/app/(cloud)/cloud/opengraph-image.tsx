import { DARK, OG_SIZE, renderCard } from "@/lib/og-card";

export const alt = "Sider Cloud: managed Sider databases, in public alpha";
export const size = OG_SIZE;
export const contentType = "image/png";

export default function Image() {
  return renderCard({
    site: "Sider Cloud",
    tag: "Public alpha",
    headline: ["Move at wire-speed.", "Durable before every OK."],
    body: "Managed Sider databases, each in its own process with its own log, tables and token.",
    facts: [
      { label: "Clients", value: "Redis clients, Go, Python" },
      { label: "Engine", value: "LSM tree in Go" },
      { label: "Region", value: "ind-tbn-1" },
    ],
    colors: DARK,
  });
}
