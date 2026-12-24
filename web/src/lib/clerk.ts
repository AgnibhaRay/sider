/* Whether Clerk has a publishable key. Clerk's hooks throw without a provider,
   so everything that needs one checks this first. Inlined at build time. */
export const clerkEnabled = (process.env.NEXT_PUBLIC_CLERK_PUBLISHABLE_KEY ?? "").startsWith("pk_");
