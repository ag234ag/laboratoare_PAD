# Copyright (c) HashiCorp, Inc.
# SPDX-License-Identifier: MPL-2.0

variable "region" {
  description = "AWS region"
  type        = string
  default     = "eu-central-1"
}

variable "github_repository" {
  description = "Repo-ul GitHub (owner/nume) care are voie să facă deploy prin OIDC"
  type        = string
  default     = "ag234ag/laboratoare_PAD"
}

variable "github_oidc_subject_prefix" {
  description = "Prefixul subject-ului OIDC imutabil (owner și repo cu ID-uri numerice). Se află cu: curl -s https://api.github.com/repos/OWNER/REPO/actions/oidc/customization/sub"
  type        = string
  default     = "repo:ag234ag@188688219/laboratoare_PAD@1381365833"
}

variable "github_deploy_branch" {
  description = "Branch-ul din care GitHub Actions are voie să facă deploy"
  type        = string
  default     = "lab4" # trebuie să coincidă cu condiția job-ului deploy din ci-cd.yml
}
