import React from "react";
import Link from "next/link";
import { clerkEnabled } from "@/lib/clerk";
import { CloudPageHeader } from "./CloudPageHeader";

/* The frame around Clerk's forms, or an explanation when Clerk is not set up. */
export function AuthShell({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <div className="min-h-screen bg-[#0e0e0e] text-white flex flex-col font-sans antialiased">
      <CloudPageHeader badge="Alpha">
        <Link href="/docs" className="hover:text-white transition-colors">
          Docs
        </Link>
      </CloudPageHeader>
      <main className="flex-1 flex flex-col items-center justify-center p-4 sm:p-6 my-8">
        <h1 className="sr-only">{title}</h1>
        {clerkEnabled ? (
          children
        ) : (
          <div className="w-full max-w-md bg-[#191919] rounded-[30px] border border-[#414042] p-7 sm:p-8">
            <h2 className="text-[22px] font-medium tracking-tight">Sign-in is not set up</h2>
            <p className="text-[14px] text-[#a7a9ac] leading-relaxed mt-2">
              This deployment has no Clerk keys, so nobody can sign in. The file .env.example in the web folder lists
              what is missing. The console still offers a demo with simulated data.
            </p>
            <Link
              href="/console"
              className="mt-6 inline-block px-5 py-2.5 rounded-[30px] bg-[#405bff] hover:bg-[#344bd6] text-[13px] font-medium transition-all"
            >
              Open the console
            </Link>
          </div>
        )}
      </main>
    </div>
  );
}
