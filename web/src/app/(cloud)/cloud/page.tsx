import { CloudLanding } from "@/components/cloud/CloudLanding";
import { pageMetadata } from "@/lib/site";

export const metadata = pageMetadata("cloud", {
  title: "Sider Cloud | Hosted SiderDB databases",
  description:
    "Create a Sider database and connect with a Redis client, Go or Python. Each database is its own process and token. Public alpha.",
  path: "/",
});

export default function CloudPage() {
  return <CloudLanding />;
}
