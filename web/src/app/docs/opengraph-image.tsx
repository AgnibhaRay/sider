import { DARK, OG_SIZE, renderCard } from "@/lib/og-card";

export const alt = "Sider documentation";
export const size = OG_SIZE;
export const contentType = "image/png";

export default function Image() {
  return renderCard({
    site: "Sider Docs",
    tag: "Reference",
    headline: ["Clients, protocols", "and storage engine."],
    body: "How to connect over RESP2, what the line protocol replies, and what the engine guarantees after a crash.",
    facts: [
      { label: "TCP", value: "RESP2 and line protocol" },
      { label: "HTTP", value: "Stats, keys, exec, events" },
    ],
    colors: DARK,
  });
}
