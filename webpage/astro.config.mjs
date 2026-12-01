import { defineConfig } from "astro/config";
import starlight from "@astrojs/starlight";
import mermaid from "astro-mermaid";

export default defineConfig({
  redirects: {
    "/docs": "/docs/getting-started",
  },
  integrations: [
    mermaid(),
    starlight({
      components: {
        Banner: "./src/components/DevBanner.astro",
      },
      favicon: "/favicon.svg",
      title: "Zart",
      description:
        "Durable Execution for Rust — workflows that survive failure",
      logo: {
        light: "./src/assets/logo-light.svg",
        dark: "./src/assets/logo-dark.svg",
        replacesTitle: false,
      },
      social: [
        {
          icon: "github",
          label: "GitHub",
          href: "https://github.com/paulosuzart/zart",
        },
        {
          icon: "twitter",
          label: "X",
          href: "https://x.com/RunZart",
        },
      ],
      customCss: ["./src/styles/custom.css"],
      sidebar: [
        // ── Learn ──────────────────────────────────────────────
        {
          label: "Learn",
          items: [
            { label: "About", link: "/docs/about" },
            { label: "Getting Started", link: "/docs/getting-started" },
          ],
        },

        // ── Concepts ───────────────────────────────────────────
        {
          label: "Concepts",
          items: [
            { label: "Durable Execution", link: "/docs/concepts/durable-execution" },
            { label: "Steps", link: "/docs/concepts/steps" },
            { label: "Flow Control", link: "/docs/concepts/flow-control" },
            { label: "Error Handling", link: "/docs/concepts/error-handling" },
            { label: "Timeouts & Cancellation", link: "/docs/concepts/timeouts" },
            { label: "Transactions", link: "/docs/concepts/transactions" },
            { label: "Recurring Durable Executions", link: "/docs/concepts/recurring-durable" },
          ],
        },

        // ── SDKs ───────────────────────────────────────────────
        {
          label: "SDKs",
          items: [
            {
              label: "Python",
              items: [
                { label: "Overview & Quickstart", link: "/docs/python" },
                { label: "Transactions", link: "/docs/python/transactions" },
                { label: "Examples", link: "/docs/python/examples" },
              ],
            },
            {
              label: "TypeScript (Effect v4)",
              items: [
                { label: "Overview & Quickstart", link: "/docs/typescript" },
                { label: "Transactions", link: "/docs/typescript/transactions" },
                { label: "Examples", link: "/docs/typescript/examples" },
              ],
            },
          ],
        },

        // ── API Reference ──────────────────────────────────────
        {
          label: "API Reference",
          items: [
            { label: "Free Functions", link: "/docs/api/free-functions" },
            { label: "Macros", link: "/docs/api/macros" },
            {
              label: "Execution Management",
              link: "/docs/api/execution-management",
            },
            { label: "Error Types", link: "/docs/api/error-types" },
          ],
        },

        // ── Operations ─────────────────────────────────────────
        {
          label: "Operations",
          autogenerate: { directory: "docs/admin" },
        },

        // ── Integrations ───────────────────────────────────────
        {
          label: "Integrations",
          items: [
            { label: "AutoAgents (zart-autoagents)", link: "/docs/integrations/autoagents" },
          ],
        },

        // ── Examples ───────────────────────────────────────────
        {
          label: "Examples",
          items: [
            { label: "Brewery Finder", link: "/docs/examples/brewery-finder" },
            { label: "Approval Workflow", link: "/docs/examples/approval-workflow" },
            { label: "Parallel Steps", link: "/docs/examples/parallel-steps" },
            { label: "Error Handling", link: "/docs/examples/error-handling" },
            { label: "Durable Loops", link: "/docs/examples/durable-loops" },
            { label: "Sleep", link: "/docs/examples/sleep" },
            { label: "Retry Simulation", link: "/docs/examples/retry-simulation" },
            { label: "AutoAgents LLM Agent", link: "/docs/examples/autoagents-agent" },
            { label: "AutoAgents Durable ReAct", link: "/docs/examples/autoagents-durable" },
            { label: "Scheduler-Only", link: "/docs/examples/scheduler-only" },
          ],
        },

        // ── Deployment ─────────────────────────────────────────
        {
          label: "Deployment",
          items: [
            { label: "Options", link: "/docs/deployment/options" },
            { label: "Observability", link: "/docs/deployment/observability" },
          ],
        },

        // ── Coming Soon sections hidden for now ──
        // Content preserved in: /java-sdk/, /http-api/
      ],
    }),
  ],
});
