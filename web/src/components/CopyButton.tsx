"use client";

import React, { useEffect, useState } from "react";

interface CopyButtonProps {
  text: string;
  label?: string;
  copiedLabel?: string;
  className?: string;
}

export function CopyButton({ text, label = "Copy", copiedLabel = "Copied", className }: CopyButtonProps) {
  const [state, setState] = useState<"idle" | "copied" | "failed">("idle");

  useEffect(() => {
    if (state === "idle") return;
    const timer = setTimeout(() => setState("idle"), 1600);
    return () => clearTimeout(timer);
  }, [state]);

  const copy = async () => {
    try {
      await navigator.clipboard.writeText(text);
      setState("copied");
    } catch {
      setState("failed"); // permission denied, or the page is not served over https
    }
  };

  return (
    <button type="button" onClick={copy} className={className}>
      <span aria-live="polite">
        {state === "copied" ? copiedLabel : state === "failed" ? "Copying is blocked" : label}
      </span>
    </button>
  );
}
