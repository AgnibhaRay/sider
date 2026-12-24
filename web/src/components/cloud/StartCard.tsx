"use client";

import React, { useState } from "react";
import Link from "next/link";
import { clerkEnabled } from "@/lib/clerk";
import { useAccount } from "@/lib/use-account";
import { LaserBorderCard } from "../LaserBorderCard";

const FACTS = [
  { label: "Isolation", value: "One engine process per database" },
  { label: "Access", value: "One token per database" },
  { label: "Durability", value: "Every write synced before it is acknowledged" },
  { label: "Replication", value: "None: one machine, one copy" },
];

const PRIMARY =
  "w-full sm:w-auto px-6 py-2.5 rounded-[30px] bg-[#405bff] hover:bg-[#344bd6] text-white text-[13px] font-medium transition-all flex items-center justify-center";

export function StartCard() {
  const { isLoaded, isSignedIn, user } = useAccount();
  const [step, setStep] = useState<1 | 2>(1);

  return (
    <LaserBorderCard glowColor="#405bff">
      <div className="p-4 sm:p-8">
        <div className="flex items-center justify-between border-b border-[#414042] pb-5 mb-6">
          <div className="flex items-center gap-3">
            <span
              aria-hidden="true"
              className="flex items-center justify-center w-8 h-8 rounded-full bg-[#405bff] text-white text-[13px] font-semibold"
            >
              {step}
            </span>
            <div aria-live="polite">
              <h2 className="text-[16px] font-medium text-white">
                {step === 1 ? "Step 1: Your account" : "Step 2: What you get"}
              </h2>
              <p className="text-[12px] text-[#a7a9ac]">
                {step === 1 ? "Databases belong to the account that creates them." : "Read this before you store anything."}
              </p>
            </div>
          </div>
          <span aria-hidden="true" className="text-[11px] font-mono font-medium text-[#8a8b8f]">
            0{step} / 02
          </span>
        </div>

        {step === 1 && (
          <div className="space-y-5">
            {isLoaded && isSignedIn && (
              <div className="p-4 rounded-[16px] border border-[#405bff]/50 bg-[#405bff]/10">
                <div className="text-[13px] font-medium text-white">Signed in{user.fullName ? ` as ${user.fullName}` : ""}</div>
                <div className="text-[11px] font-mono text-[#a7a9ac]">{user.primaryEmailAddress?.emailAddress}</div>
              </div>
            )}
            {isLoaded && !isSignedIn && clerkEnabled && (
              <div className="flex items-center gap-3">
                <Link
                  href="/sign-in"
                  className="flex-1 h-11 rounded-[30px] border border-[#414042] bg-[#191919] text-[13px] font-medium text-white hover:bg-[#2c2c2c] transition-colors flex items-center justify-center"
                >
                  Sign in
                </Link>
                <Link
                  href="/sign-up"
                  className="flex-1 h-11 rounded-[30px] border border-[#405bff]/40 bg-[#405bff]/10 text-[13px] font-medium text-[#8c9cff] hover:bg-[#405bff]/20 transition-colors flex items-center justify-center"
                >
                  Create account
                </Link>
              </div>
            )}
            {!clerkEnabled && (
              <p className="p-4 rounded-[16px] bg-[#0e0e0e] border border-[#414042] text-[13px] text-[#d1d3d4]">
                Sign-in is not set up on this deployment. The console still has a demo with simulated data.
              </p>
            )}
            <div className="pt-4 border-t border-[#414042] flex justify-end">
              <button type="button" onClick={() => setStep(2)} className={PRIMARY}>
                Next: what you get
              </button>
            </div>
          </div>
        )}

        {step === 2 && (
          <div className="space-y-5">
            <dl className="space-y-2.5">
              {FACTS.map((fact) => (
                <div
                  key={fact.label}
                  className="flex items-center justify-between gap-4 text-[12.5px] p-3.5 rounded-[12px] bg-[#0e0e0e] border border-[#414042]"
                >
                  <dt className="text-[#a7a9ac]">{fact.label}</dt>
                  <dd className="font-mono text-white text-right">{fact.value}</dd>
                </div>
              ))}
            </dl>
            <div className="p-4 rounded-[16px] border border-[#405bff]/30 bg-[#405bff]/5 text-[12px] text-[#a7a9ac] leading-relaxed">
              <strong className="block font-semibold text-white mb-1">This is a public alpha</strong>
              There is no uptime promise and there are no backups. Connections to a database are not encrypted. Keep the
              original of your data somewhere else, and store nothing secret.
            </div>
            <div className="pt-4 border-t border-[#414042] flex flex-col-reverse sm:flex-row items-stretch sm:items-center justify-between gap-3">
              <button
                type="button"
                onClick={() => setStep(1)}
                className="text-[12px] text-[#a7a9ac] hover:text-white underline text-center sm:text-left py-1"
              >
                Back to step 1
              </button>
              <Link href="/console" className={PRIMARY}>
                Open the console
              </Link>
            </div>
          </div>
        )}
      </div>
    </LaserBorderCard>
  );
}
