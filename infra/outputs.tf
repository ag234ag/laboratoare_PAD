# Copyright (c) HashiCorp, Inc.
# SPDX-License-Identifier: MPL-2.0

output "cluster_endpoint" {
  description = "Endpoint for EKS control plane"
  value       = module.eks.cluster_endpoint
}

output "cluster_security_group_id" {
  description = "Security group ids attached to the cluster control plane"
  value       = module.eks.cluster_security_group_id
}

output "region" {
  description = "AWS region"
  value       = var.region
}

output "cluster_name" {
  description = "Kubernetes Cluster Name"
  value       = module.eks.cluster_name
}

output "ecr_repository_urls" {
  description = "Adresele registrelor ECR pentru imaginile aplicației"
  value       = { for k, r in aws_ecr_repository.app : k => r.repository_url }
}

output "ecr_registry" {
  description = "Registry-ul ECR (pentru docker login)"
  value       = split("/", aws_ecr_repository.app["pad-api"].repository_url)[0]
}

output "github_actions_role_arn" {
  description = "Pune valoarea în variabila AWS_ROLE_ARN din GitHub (Settings → Secrets and variables → Actions)"
  value       = aws_iam_role.github_actions.arn
}
