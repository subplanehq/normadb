#!/usr/bin/env bash
set -euo pipefail

usage() {
    echo "usage: $0 [--dry-run] [--branch <name>]" >&2
    exit 2
}

dry_run=0
branch=main
while [ "$#" -gt 0 ]; do
    case "$1" in
        --dry-run) dry_run=1 ;;
        --branch)
            [ "$#" -ge 2 ] || usage
            branch="$2"
            shift
            ;;
        -h|--help) usage ;;
        *) usage ;;
    esac
    shift
done

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
policy="$root/.github/branch-protection.json"
if [ ! -f "$policy" ]; then
    echo "error: policy file not found: $policy" >&2
    exit 1
fi

if [ "$dry_run" -eq 1 ]; then
    repo="$(gh repo view --json nameWithOwner -q .nameWithOwner 2>/dev/null || echo '<owner>/<repo>')"
else
    repo="$(gh repo view --json nameWithOwner -q .nameWithOwner)"
fi

repo_settings='{"allow_squash_merge":true,"allow_merge_commit":false,"allow_rebase_merge":false,"squash_merge_commit_title":"PR_TITLE","squash_merge_commit_message":"PR_BODY","delete_branch_on_merge":true}'

if [ "$dry_run" -eq 1 ]; then
    echo "gh api -X PUT repos/$repo/branches/$branch/protection --input $policy"
    cat "$policy"
    echo
    echo "gh api -X PATCH repos/$repo --input -"
    echo "$repo_settings"
    exit 0
fi

echo "Applying branch protection to $repo/$branch from $policy"
gh api -X PUT "repos/$repo/branches/$branch/protection" \
    -H "Accept: application/vnd.github+json" \
    --input "$policy" > /dev/null

echo "Restricting $repo to squash merges"
printf '%s' "$repo_settings" | gh api -X PATCH "repos/$repo" \
    -H "Accept: application/vnd.github+json" \
    --input - > /dev/null

gh api "repos/$repo/branches/$branch/protection" \
    --jq '{
        required_status_checks: .required_status_checks.contexts,
        strict: .required_status_checks.strict,
        enforce_admins: .enforce_admins.enabled,
        linear_history: .required_linear_history.enabled,
        force_pushes: .allow_force_pushes.enabled,
        deletions: .allow_deletions.enabled,
        conversation_resolution: .required_conversation_resolution.enabled
    }'
