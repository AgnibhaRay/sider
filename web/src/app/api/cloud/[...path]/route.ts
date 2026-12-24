import { auth } from "@clerk/nextjs/server";
import { clerkEnabled } from "@/lib/clerk";
import { fail, forward } from "@/lib/cloud-gateway";

// Event streams stay open; see STREAM_MS in cloud-gateway.ts.
export const maxDuration = 300;

async function handle(request: Request, { params }: { params: Promise<{ path: string[] }> }) {
  if (!clerkEnabled || !process.env.CLERK_SECRET_KEY) {
    return fail(503, "auth_not_configured", "sign-in is not configured on this deployment");
  }
  const { userId } = await auth();
  if (!userId) return fail(401, "signed_out", "sign in to use the console");
  return forward(request, (await params).path, userId, {
    url: process.env.SIDER_CLOUD_URL,
    adminToken: process.env.SIDER_CLOUD_ADMIN_TOKEN,
  });
}

export const GET = handle;
export const POST = handle;
export const DELETE = handle;
