import React from "react";
import { CARD, SECONDARY } from "./ui";

interface NoticeProps {
  title: string;
  text?: string;
  onDemo?: () => void;
  children?: React.ReactNode;
}

/* The whole page while there is nothing to manage. */
export function Notice({ title, text, onDemo, children }: NoticeProps) {
  return (
    <main className="flex-1 flex items-center justify-center p-4 sm:p-6">
      <div className={`${CARD} w-full max-w-lg text-center py-12`}>
        <h1 className="text-[28px] font-medium text-white tracking-tight">{title}</h1>
        {text && <p className="text-[14px] text-[#a7a9ac] leading-relaxed mt-2">{text}</p>}
        {(children || onDemo) && (
          <div className="flex flex-wrap items-center justify-center gap-3 mt-6">
            {children}
            {onDemo && (
              <button type="button" onClick={onDemo} className={SECONDARY}>
                Try the demo with simulated data
              </button>
            )}
          </div>
        )}
      </div>
    </main>
  );
}
