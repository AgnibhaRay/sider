import { OG_SIZE, IVORY, renderCard } from "@/lib/og-card";

export const alt = "Introducing Sider 2.3";
export const size = OG_SIZE;
export const contentType = "image/png";

export default function Image() {
  return renderCard({
    site: "Sider",
    tag: "Release",
    headline: ["Introducing", "Sider 2.3"],
    body: "Every write is on disk before it says OK. Now on several machines.",
    facts: [
      { label: "Dependencies", value: "None" },
      { label: "Clients", value: "Any RESP2 Redis client" },
      { label: "Machines", value: "One primary, any number of replicas" },
    ],
    colors: IVORY,
  });
}
