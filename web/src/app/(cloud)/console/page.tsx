import { Console } from "@/components/console/Console";
import { pageMetadata } from "@/lib/site";

export const metadata = pageMetadata("cloud", {
  title: "Console | Sider Cloud",
  description: "Manage your Sider databases.",
  path: "/console",
  index: false,
});

export default function ConsolePage() {
  return <Console />;
}
