import { SignUp } from "@clerk/nextjs";
import { AuthShell } from "@/components/cloud/AuthShell";
import { pageMetadata } from "@/lib/site";

export const metadata = pageMetadata("cloud", {
  title: "Create an account | Sider Cloud",
  description: "Create an account to manage Sider databases.",
  path: "/sign-up",
  index: false,
});

export default function SignUpPage() {
  return (
    <AuthShell title="Create a Sider Cloud account">
      <SignUp
        routing="path"
        path="/sign-up"
        signInUrl="/sign-in"
        forceRedirectUrl="/console"
        signInForceRedirectUrl="/console"
      />
    </AuthShell>
  );
}
