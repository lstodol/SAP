#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
GitHub Pull Request script:
##########################################################################
This script creates GitHub Pull Request.
##########################################################################

Calling locally:
python create_pull_request.py --sourceGitBranch feature-branch --destinationGitBranch develop --gitHubToken <token> --pullRequestBodyMessage <message>

@Author: Manoj Shekhawat
@Date:  2024-02-23
@Links:
  https://requests.readthedocs.io/en/latest/
  https://docs.python.org/3/library/argparse.html
  https://pygithub.readthedocs.io/en/stable/introduction.html

@Modified by: Jakub Gutkowski
@Date: 2025-02-21
@Changes: added pullRequestBodyMessage and AUTO_MERGE
"""

import logging
import argparse
import sys
from github import Github
from github import GithubException

# Parser for command-line options, arguments and sub-commands
parser = argparse.ArgumentParser(
    prog="__name__",
    description="Create a pull request in a GitHub repository",
    epilog="Usage: python create_pull_request.py -sourceGitBranch feature-branch --destinationGitBranch develop --gitHubToken <token> --pullRequestBodyMessage <message> --AUTO_MERGE true/false",
)

# Add command-line arguments
parser.add_argument(
    "-s",
    "--sourceGitBranch",
    type=str,
    help="Source branch to create pull request from",
)
parser.add_argument(
    "-d",
    "--destinationGitBranch",
    type=str,
    help="Destination branch to create pull request to",
)
parser.add_argument(
    "-g", "--gitHubToken", type=str, help="GitHub token to authenticate the user"
)
parser.add_argument(
    "-prm",
    "--pullRequestBodyMessage",
    type=str,
    help="Message to add to pull request body",
)
parser.add_argument("-am", "--AUTO_MERGE", type=str, help="Automatic merge flag")


# Parse the command-line arguments
args = parser.parse_args()

# create logger
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# Ensure logs are flushed immediately
handler = logging.StreamHandler(sys.stdout)
handler.setLevel(logging.INFO)
formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
handler.setFormatter(formatter)
logger.addHandler(handler)

# Ensure unhandled exceptions are logged
sys.stdout.flush()


def create_pull_request():
    """
    Create a pull request in a GitHub repository
    """
    # Personal access token for authentication
    token = args.gitHubToken

    # Repository information
    repo_owner = "CXS"
    repo_name = "e2e-data-products"

    # Pull request details
    title = f"Automated PR: {args.sourceGitBranch}"
    body = f"{args.pullRequestBodyMessage}"

    # Reviewers
    reviewers = ["C5389693", "C5389688", "C5389694"]  # Vlad, Jakub, Mateusz

    # Create a Github instance using the Personal Access Token
    g = Github(base_url="https://github.tools.sap/api/v3", login_or_token=token)

    # Get the repository
    repo = g.get_repo(f"{repo_owner}/{repo_name}")

    # Get AUTO_MERGE flag
    AUTO_MERGE = args.AUTO_MERGE == "true"

    # Create the pull request
    try:
        pull_request = repo.create_pull(
            title=title,
            body=body,
            head=f"{args.sourceGitBranch}",
            base=f"{args.destinationGitBranch}",
        )

        # Add reviewers to the pull request
        pull_request.create_review_request(reviewers=reviewers)

        logger.info(
            f'Pull request with title "{pull_request.title}" created successfully!'
        )

        logger.info(f'Pull request "{pull_request.title}" created successfully!')

        # Auto-merge if enabled
        if AUTO_MERGE:
            logger.info(
                f"Auto-merge enabled. Attempting to merge PR #{pull_request.number}..."
            )
            pull_request.merge(
                commit_message=f"Auto-merged {args.sourceGitBranch} into {args.destinationGitBranch}"
            )
            logger.info(f"Pull request #{pull_request.number} merged successfully!")

    except GithubException as e:
        logger.warning(f"Error creating pull request: {e}")


if __name__ == "__main__":
    """
    Main function
    """
    logger.info("GitHub Python script started")

    if args.sourceGitBranch:
        logger.info(f"sourceGitBranch: {args.sourceGitBranch}")
    if args.destinationGitBranch:
        logger.info(f"destinationGitBranch: {args.destinationGitBranch}")
    if args.pullRequestBodyMessage:
        logger.info(f"pullRequestBodyMessage: {args.pullRequestBodyMessage}")
    if args.AUTO_MERGE:
        logger.info(f"AUTO_MERGE: {args.AUTO_MERGE}")

    create_pull_request()

    logger.info("GitHub Python script done!")
