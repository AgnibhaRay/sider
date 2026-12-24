"use client";

import { useUser } from "@clerk/nextjs";
import { clerkEnabled } from "./clerk";

const signedOut = { isLoaded: true, isSignedIn: false, user: null } as const;

/* useUser, for deployments that may not have Clerk. */
export const useAccount: () => ReturnType<typeof useUser> = clerkEnabled ? useUser : () => signedOut;
