import React from "react";
import { AuthProvider } from "@/components/AuthProvider";

export default function CloudLayout({ children }: { children: React.ReactNode }) {
  return <AuthProvider>{children}</AuthProvider>;
}
