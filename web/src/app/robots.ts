import type { MetadataRoute } from "next";
import { headers } from "next/headers";
import { SITES, siteForHost } from "@/lib/site";

export default async function robots(): Promise<MetadataRoute.Robots> {
  const site = SITES[siteForHost((await headers()).get("host"))];
  return {
    rules: { userAgent: "*", allow: "/", disallow: "/api/" },
    sitemap: `${site.url}/sitemap.xml`,
  };
}
