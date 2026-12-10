# Acces pentru GitHub Actions prin OIDC: workflow-ul primește credențiale temporare,
# fără access key-uri AWS salvate în GitHub.

resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

data "aws_iam_policy_document" "github_assume_role" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github.arn]
    }

    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }

    # Doar workflow-urile rulate din branch-ul de deploy al acestui repo.
    # Repo-ul folosește subject-ul OIDC imutabil (cu ID-uri numerice); formatul clasic
    # rămâne acceptat pentru cazul în care opțiunea este dezactivată.
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values = [
        "${var.github_oidc_subject_prefix}:ref:refs/heads/${var.github_deploy_branch}",
        "repo:${var.github_repository}:ref:refs/heads/${var.github_deploy_branch}",
      ]
    }
  }
}

# Nume fix: ARN-ul rămâne același după destroy/apply, deci variabila AWS_ROLE_ARN
# din GitHub se setează o singură dată.
resource "aws_iam_role" "github_actions" {
  name               = "pad-github-actions"
  assume_role_policy = data.aws_iam_policy_document.github_assume_role.json
}

data "aws_iam_policy_document" "github_actions" {
  statement {
    sid       = "EcrLogin"
    actions   = ["ecr:GetAuthorizationToken"]
    resources = ["*"]
  }

  statement {
    sid = "EcrPush"
    actions = [
      "ecr:BatchCheckLayerAvailability",
      "ecr:BatchGetImage",
      "ecr:CompleteLayerUpload",
      "ecr:GetDownloadUrlForLayer",
      "ecr:InitiateLayerUpload",
      "ecr:PutImage",
      "ecr:UploadLayerPart",
    ]
    resources = [for r in aws_ecr_repository.app : r.arn]
  }

  statement {
    sid       = "EksDiscover"
    actions   = ["eks:ListClusters"]
    resources = ["*"]
  }

  statement {
    sid       = "EksKubeconfig"
    actions   = ["eks:DescribeCluster"]
    resources = [module.eks.cluster_arn]
  }
}

resource "aws_iam_role_policy" "github_actions" {
  name   = "deploy"
  role   = aws_iam_role.github_actions.id
  policy = data.aws_iam_policy_document.github_actions.json
}
