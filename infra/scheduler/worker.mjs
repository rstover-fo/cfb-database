// Cloudflare Worker that dispatches the Daily Season Load workflow on a cron
// trigger, because GitHub's own schedule event can run hours late.
//
// Scheduled handler only: there is deliberately no fetch handler, so the Worker
// exposes no public endpoint. It sends one request and never retries -- a
// timeout can hide a dispatch that worked, and a retry would pay for a second
// load. The GitHub cron in daily-load.yml is the fallback.

const TIMEOUT_MS = 30_000;

export default {
  async scheduled(_controller, env) {
    const token = env.GITHUB_DISPATCH_TOKEN;
    if (!token) {
      throw new Error("GITHUB_DISPATCH_TOKEN is not set");
    }
    const { GITHUB_OWNER, GITHUB_REPO, WORKFLOW_FILE, GIT_REF } = env;
    const url =
      `https://api.github.com/repos/${GITHUB_OWNER}/${GITHUB_REPO}` +
      `/actions/workflows/${WORKFLOW_FILE}/dispatches`;

    const response = await fetch(url, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${token}`,
        Accept: "application/vnd.github+json",
        "Content-Type": "application/json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "daily-load-scheduler",
      },
      body: JSON.stringify({ ref: GIT_REF }),
      signal: AbortSignal.timeout(TIMEOUT_MS),
    });
    console.log(`dispatch ${WORKFLOW_FILE} ref=${GIT_REF}: HTTP ${response.status}`);

    if (response.status !== 204) {
      const detail = (await response.text()).slice(0, 500);
      throw new Error(`workflow dispatch failed: HTTP ${response.status}: ${detail}`);
    }
  },
};
