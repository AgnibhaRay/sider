import { SiderDbLanding } from "@/components/SiderDbLanding";
import { pageMetadata } from "@/lib/site";

export const metadata = pageMetadata("db", {
  title: "SiderDB: a crash-safe key-value store in Go",
  description:
    "Open-source log-structured key-value store with TTLs, atomic operations and pub/sub. No dependencies, works with Redis clients, and fsyncs every write before it says OK.",
  path: "/",
});

export default function Home() {
  return <SiderDbLanding />;
}
