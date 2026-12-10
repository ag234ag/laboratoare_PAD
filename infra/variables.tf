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

variable "github_deploy_branch" {
  description = "Branch-ul din care GitHub Actions are voie să facă deploy"
  type        = string
  default     = "lab4" # trebuie să coincidă cu condiția job-ului deploy din ci-cd.yml
}
