import type { MetadataRoute } from "next";
import { headers } from "next/headers";
import { SITES, siteForHost } from "@/lib/site";

export default async function sitemap(): Promise<MetadataRoute.Sitemap> {
  const id = siteForHost((await headers()).get("host"));
  const paths = id === "cloud" ? ["/", "/docs"] : ["/"];
  return paths.map((path) => ({ url: SITES[id].url + path }));
}
