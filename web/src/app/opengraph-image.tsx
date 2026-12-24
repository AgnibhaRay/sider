import { OG_SIZE, IVORY, renderCard } from "@/lib/og-card";

export const alt = "Introducing Sider 2.2";
export const size = OG_SIZE;
export const contentType = "image/png";

export default function Image() {
  return renderCard({
    site: "Sider",
    tag: "Release",
    headline: ["Introducing", "Sider 2.2"],
    body: "A key-value store that syncs every write to disk before it says OK.",
    facts: [
      { label: "Dependencies", value: "None" },
      { label: "Clients", value: "Any RESP2 Redis client" },
      { label: "Storage", value: "Checksummed LSM tree" },
    ],
    colors: IVORY,
  });
}
