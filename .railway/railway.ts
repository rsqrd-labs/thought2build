import { defineRailway, github, project, service } from "railway/iac";

// Own only the application services. Postgres, Redis and their volumes stay
// outside this partial. Keep the partial name stable across deployments.
export const partial = "application";

export default defineRailway(() => {
  const repo = "rsqrd-labs/thought2build";
  const rootDirectory = "/backend";
  const build = { buildEnvironment: "V3", builder: "RAILPACK" } as const;
  const replicas = { sfo: 1 };
  const restart = { restartPolicyType: "ON_FAILURE", restartPolicyMaxRetries: 10 } as const;

  const backend = service("backend", {
    source: github(repo, { rootDirectory, branch: "main", checkSuites: true }),
    build,
    replicas,
    domains: ["api.thought2build.com"],
    deploy: {
      ...restart,
      preDeployCommand: ["sh entrypoint.sh --prepare-only"],
      startCommand: "sh entrypoint.sh --compact",
      healthcheckPath: "/health",
      healthcheckTimeout: 45,
      // Both queue consumers live inside the HTTP process.
      sleepApplication: false,
    },
  });

  // No branch trigger on the stopped rollback services.
  const standby = (name: string, settings: string) => service(name, {
    // github() defaults to main. Preserve the unlinked source explicitly.
    source: { type: "github", repo, rootDirectory },
    build,
    replicas,
    deploy: { ...restart, startCommand: `uv run --no-sync arq worker.${settings}` },
  });

  return project("thought2build", {
    id: "44e9925b-ac61-4590-be8c-e4a5e4d49cc4",
    variables: { managed: false },
    resources: [
      backend,
      standby("worker", "WorkerSettings"),
      standby("worker-fast", "FastWorkerSettings"),
    ],
  });
});
