import { ReleasePage } from "@/components/release/ReleasePage";
import { pageMetadata } from "@/lib/site";

export const metadata = pageMetadata("db", {
  title: "Introducing Sider 2.2",
  description:
    "A key-value store that syncs every write to disk before it says OK. One Go binary, no dependencies, and it works with Redis clients.",
  path: "/",
});

export default function Home() {
  return <ReleasePage />;
}
