import type { Metadata } from "next";
import { Inter } from "next/font/google";
import { SITES } from "@/lib/site";
import "./globals.css";

const inter = Inter({
  subsets: ["latin"],
  variable: "--font-inter",
  weight: ["400", "500", "600", "700"],
  display: "swap",
});

/* Titles, descriptions and canonical URLs are per page; see lib/site.ts. */
export const metadata: Metadata = {
  metadataBase: new URL(SITES.db.url),
  title: "Sider",
  authors: [{ name: "Agnibha Ray", url: "https://github.com/AgnibhaRay" }],
  creator: "Agnibha Ray",
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="en" className={inter.variable} data-scroll-behavior="smooth">
      <body className="antialiased selection:bg-black selection:text-white">{children}</body>
    </html>
  );
}
