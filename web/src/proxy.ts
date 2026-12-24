import { NextResponse } from "next/server";
import type { NextFetchEvent, NextRequest } from "next/server";
import { clerkMiddleware } from "@clerk/nextjs/server";
import { SITES, siteForHost } from "@/lib/site";
import { clerkEnabled } from "@/lib/clerk";

const withClerk = clerkMiddleware();

/* Picks the site by host. For /api/cloud it only reads the Clerk session; the
   route handler is what refuses callers without one. */
export function proxy(request: NextRequest, event: NextFetchEvent) {
  const { pathname, search, searchParams } = request.nextUrl;

  if (pathname.startsWith("/api/")) {
    return clerkEnabled && process.env.CLERK_SECRET_KEY ? withClerk(request, event) : NextResponse.next();
  }

  const host = request.headers.get("host");
  if (pathname === "/") {
    if (siteForHost(host) === "cloud" || searchParams.get("view") === "cloud") {
      return NextResponse.rewrite(new URL("/cloud", request.url));
    }
    return NextResponse.next();
  }

  // The Cloud pages have one address: they are not served on the SiderDB domain.
  if (host?.includes("siderdb")) {
    const path = pathname === "/cloud" ? "/" : pathname;
    return NextResponse.redirect(new URL(path + search, SITES.cloud.url), 307);
  }
  return NextResponse.next();
}

export const config = {
  matcher: [
    "/",
    "/api/cloud/:path*",
    "/cloud",
    "/console/:path*",
    "/sign-in/:path*",
    "/sign-up/:path*",
  ],
};
