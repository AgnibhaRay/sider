"use client";

import React, { useState } from "react";
import Link from "next/link";
import { UserButton } from "@clerk/nextjs";
import { clerkEnabled } from "@/lib/clerk";
import { useAccount } from "@/lib/use-account";
import { CloudPageHeader } from "../cloud/CloudPageHeader";
import { createDemoSource } from "./demo-source";
import { liveSource } from "./live-source";
import { Notice } from "./Notice";
import type { ConsoleSource } from "./source";
import { PRIMARY } from "./ui";
import { Workspace } from "./Workspace";

export function Console() {
  const { isLoaded, isSignedIn, user } = useAccount();
  const [demo, setDemo] = useState<ConsoleSource | null>(null);
  const startDemo = () => setDemo(createDemoSource());

  return (
    <div className="min-h-screen bg-[#0e0e0e] text-white flex flex-col font-sans antialiased">
      {demo && (
        <div className="sticky top-0 z-50 flex flex-wrap items-center justify-center gap-x-4 gap-y-1 px-4 py-2.5 bg-[#f5cf4a] text-black text-[13px] text-center">
          <span>
            <strong>Simulated data.</strong> These databases exist only in this browser tab. No server is involved.
          </span>
          <button type="button" onClick={() => setDemo(null)} className="underline font-medium">
            Leave the demo
          </button>
        </div>
      )}
      <CloudPageHeader badge="Console" className="max-w-[1360px]">
        <Link href="/docs" className="hover:text-white transition-colors">
          Docs
        </Link>
        {isSignedIn && <UserButton />}
      </CloudPageHeader>

      {demo ? (
        <Workspace key="demo" source={demo} onDemo={startDemo} />
      ) : !isLoaded ? (
        <Notice title="Checking your session" onDemo={startDemo} />
      ) : isSignedIn ? (
        <Workspace key={user.id} source={liveSource} onDemo={startDemo} />
      ) : clerkEnabled ? (
        <Notice title="Sign in to use the console" text="Databases belong to an account." onDemo={startDemo}>
          <Link href="/sign-in" className={PRIMARY}>
            Sign in
          </Link>
        </Notice>
      ) : (
        <Notice
          title="Not connected"
          text="Sign-in is not set up on this deployment, so there are no databases to show."
          onDemo={startDemo}
        />
      )}
    </div>
  );
}
