import { SignIn } from "@clerk/nextjs";
import { AuthShell } from "@/components/cloud/AuthShell";
import { pageMetadata } from "@/lib/site";

export const metadata = pageMetadata("cloud", {
  title: "Sign in | Sider Cloud",
  description: "Sign in to manage your Sider databases.",
  path: "/sign-in",
  index: false,
});

export default function SignInPage() {
  return (
    <AuthShell title="Sign in to Sider Cloud">
      <SignIn
        routing="path"
        path="/sign-in"
        signUpUrl="/sign-up"
        forceRedirectUrl="/console"
        signUpForceRedirectUrl="/console"
      />
    </AuthShell>
  );
}
