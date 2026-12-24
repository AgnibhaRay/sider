"use client";

import dynamic from "next/dynamic";
import { WhenNear } from "./WhenNear";

const ThreeDarkCanvas = dynamic(() => import("./ThreeDarkCanvas").then((m) => m.ThreeDarkCanvas), { ssr: false });

export function ConstellationBackdrop() {
  return (
    <WhenNear className="absolute inset-0 pointer-events-none">
      <ThreeDarkCanvas />
    </WhenNear>
  );
}
