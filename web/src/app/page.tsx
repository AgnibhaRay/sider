import { Analytics } from "@vercel/analytics/next";
import { ReleasePage } from "@/components/release/ReleasePage";
import { pageMetadata } from "@/lib/site";

export const metadata = pageMetadata("db", {
  title: "Introducing Sider 2.3 | SiderDB, a durable key-value store in Go",
  description:
    "A key-value store that syncs every write to disk before it says OK. It runs on several machines, is one Go binary without dependencies, and works with Redis clients.",
  path: "/",
});

export default function Home() {
  /* Counts visits without cookies. Only the public pages have it, not the console. */
  return (
    <>
      <ReleasePage />
      <Analytics />
    </>
  );
}
