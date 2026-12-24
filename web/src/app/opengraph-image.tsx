import { OG_SIZE, PUTTY, renderCard } from "@/lib/og-card";

export const alt = "SiderDB: a crash-safe key-value store in Go";
export const size = OG_SIZE;
export const contentType = "image/png";

export default function Image() {
  return renderCard({
    site: "SiderDB",
    tag: "Open source, in Go",
    headline: ["High persistence", "on silicon."],
    body: "A log-structured key-value store with TTLs and pub/sub. Every acknowledged write has been fsynced.",
    facts: [
      { label: "Dependencies", value: "None" },
      { label: "Protocol", value: "RESP2 and plain lines" },
      { label: "Storage", value: "Checksummed LSM tree" },
    ],
    colors: PUTTY,
  });
}
