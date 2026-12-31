import React from "react";
import Link from "next/link";
import { Analytics } from "@vercel/analytics/next";
import { CloudFooter } from "@/components/cloud/CloudFooter";
import { CloudPageHeader } from "@/components/cloud/CloudPageHeader";
import { CloudStrip } from "@/components/cloud/CloudStrip";
import { DocsSection } from "@/components/cloud/DocsSection";
import { pageMetadata } from "@/lib/site";

export const metadata = pageMetadata("cloud", {
  title: "Documentation | Sider",
  description:
    "Connect to Sider with redis-cli, Go, Python, Node or Java. Commands, line protocol, HTTP gateway, running on several machines and how the storage engine works.",
  path: "/docs",
});

export default function DocsPage() {
  return (
    <div className="min-h-screen bg-[#0e0e0e] text-white flex flex-col font-sans antialiased relative overflow-x-clip">
      <CloudStrip badge="Docs">How to connect to Sider and how it stores data.</CloudStrip>
      <CloudPageHeader badge="Documentation" className="max-w-[1200px] sticky top-12 z-40">
        <Link href="/cloud#build" className="hidden sm:inline hover:text-white transition-colors">
          Blueprints
        </Link>
        <Link
          href="/console"
          className="px-5 py-1.5 rounded-[30px] bg-[#405bff] hover:bg-[#344bd6] text-white font-medium transition-all"
        >
          Console
        </Link>
      </CloudPageHeader>
      <main className="flex-1">
        <DocsSection asPage />
      </main>
      <CloudFooter />
      <Analytics />
    </div>
  );
}
