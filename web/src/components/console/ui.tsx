"use client";

import React, { useEffect, useRef } from "react";

export const CARD = "bg-[#191919] rounded-[24px] sm:rounded-[30px] border border-[#414042] p-4 sm:p-6";
export const PRIMARY =
  "px-5 py-2 rounded-[30px] bg-[#405bff] hover:bg-[#344bd6] text-white text-[13px] font-medium transition-colors disabled:opacity-50 disabled:cursor-not-allowed";
export const SECONDARY =
  "px-4 py-2 rounded-[30px] border border-[#414042] bg-[#0e0e0e] text-[13px] text-[#d1d3d4] hover:text-white hover:bg-[#2c2c2c] transition-colors disabled:opacity-40 disabled:cursor-not-allowed";
export const INPUT =
  "w-full bg-[#0e0e0e] border border-[#6d6e71] px-3.5 py-2 rounded-[10px] text-[13px] font-mono text-white placeholder:text-[#8a8b8f] focus:outline-none focus:border-[#7084ff]";
export const LABEL = "block text-[11px] font-semibold text-[#a7a9ac] uppercase mb-1";

export function ErrorText({ children }: { children: React.ReactNode }) {
  return (
    <p role="alert" className="text-[13px] text-[#ff8a8a]">
      {children}
    </p>
  );
}

/* A native dialog that is open while it is mounted. */
export function Modal({ title, onClose, children }: { title: string; onClose: () => void; children: React.ReactNode }) {
  const ref = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    if (!ref.current?.open) ref.current?.showModal();
  }, []);

  return (
    <dialog
      ref={ref}
      onClose={onClose}
      aria-labelledby="modal-title"
      className="m-auto w-[min(28rem,calc(100vw-1.5rem))] bg-[#191919] text-white rounded-[30px] border border-[#414042] p-6 sm:p-7 backdrop:bg-black/80"
    >
      <h2 id="modal-title" className="text-[17px] font-medium pb-4 border-b border-[#414042] mb-5">
        {title}
      </h2>
      {children}
    </dialog>
  );
}
