// Comment on and close every open issue with exactly this title. An issue whose
// body or comments contain keepOpenMarker holds other work and stays open.
module.exports = async ({ github, context, title, keepOpenMarker }) => {
  const repo = { owner: context.repo.owner, repo: context.repo.repo };
  const runUrl = `${context.serverUrl}/${repo.owner}/${repo.repo}/actions/runs/${context.runId}`;
  const open = await github.paginate(github.rest.issues.listForRepo, {
    ...repo,
    state: "open",
    per_page: 100,
  });
  // listForRepo also returns pull requests.
  for (const issue of open.filter((i) => i.title === title && !i.pull_request)) {
    const ref = { ...repo, issue_number: issue.number };
    if (keepOpenMarker) {
      const comments = await github.paginate(github.rest.issues.listComments, {
        ...ref,
        per_page: 100,
      });
      if ([issue, ...comments].some((entry) => (entry.body || "").includes(keepOpenMarker))) {
        continue;
      }
    }
    await github.rest.issues.createComment({
      ...ref,
      body: `Run passed: ${runUrl} (${new Date().toISOString()}). Closing.`,
    });
    await github.rest.issues.update({ ...ref, state: "closed", state_reason: "completed" });
  }
};
