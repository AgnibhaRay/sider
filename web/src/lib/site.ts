import type { Metadata } from "next";

/* One deployment serves two sites, chosen by host in src/proxy.ts. */
export const SITES = {
  db: { name: "SiderDB", url: "https://siderdb.vercel.app" },
  cloud: { name: "Sider Cloud", url: "https://sider-cloud.vercel.app" },
} as const;

export type SiteId = keyof typeof SITES;

export const REPO_URL = "https://github.com/AgnibhaRay/sider";

export function siteForHost(host: string | null): SiteId {
  return host?.includes("sider-cloud") ? "cloud" : "db";
}

interface PageInfo {
  title: string;
  description: string;
  /* The public path, which differs from the route for the Cloud landing page. */
  path: string;
  index?: boolean;
}

export function pageMetadata(site: SiteId, { title, description, path, index = true }: PageInfo): Metadata {
  const { name, url } = SITES[site];
  return {
    metadataBase: new URL(url),
    title,
    description,
    alternates: { canonical: path },
    robots: index ? undefined : { index: false },
    openGraph: { type: "website", locale: "en_US", siteName: name, url: path, title, description },
    twitter: { card: "summary_large_image", title, description, creator: "@AgnibhaRay" },
  };
}
