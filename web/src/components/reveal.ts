export type AnimationVariant = "swoop-up" | "drop" | "whoop-in" | "swoop-left" | "swoop-right";

/* Only readers who accept motion get a hidden state, hence motion-safe on all
   of it. A reduced-motion rule that resets it instead does not survive the
   production build: the CSS minifier folds translate, scale and rotate into
   transform, which does not override them. */
export const REVEAL: Record<AnimationVariant, { hidden: string; shown: string }> = {
  "swoop-up": {
    hidden:
      "motion-safe:opacity-0 motion-safe:translate-y-20 motion-safe:scale-95 motion-safe:-rotate-x-12 motion-safe:blur-md",
    shown: "opacity-100 translate-y-0 scale-100 rotate-x-0 blur-none",
  },
  drop: {
    hidden:
      "motion-safe:opacity-0 motion-safe:-translate-y-16 motion-safe:scale-95 motion-safe:-rotate-1 motion-safe:blur-sm",
    shown: "opacity-100 translate-y-0 scale-100 rotate-0 blur-none",
  },
  "whoop-in": {
    hidden: "motion-safe:opacity-0 motion-safe:translate-y-10 motion-safe:scale-85 motion-safe:blur-md",
    shown: "opacity-100 translate-y-0 scale-100 blur-none",
  },
  "swoop-left": {
    hidden: "motion-safe:opacity-0 motion-safe:-translate-x-16 motion-safe:scale-95 motion-safe:blur-sm",
    shown: "opacity-100 translate-x-0 scale-100 blur-none",
  },
  "swoop-right": {
    hidden: "motion-safe:opacity-0 motion-safe:translate-x-16 motion-safe:scale-95 motion-safe:blur-sm",
    shown: "opacity-100 translate-x-0 scale-100 blur-none",
  },
};
