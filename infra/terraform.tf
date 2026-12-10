# Copyright (c) HashiCorp, Inc.
# SPDX-License-Identifier: MPL-2.0

terraform {

  # cloud {
  #   workspaces {
  #     name = "learn-terraform-eks"
  #   }
  # }

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "6.74.0"
    }

    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }

    tls = {
      source  = "hashicorp/tls"
      version = "4.4.2"
    }

    cloudinit = {
      source  = "hashicorp/cloudinit"
      version = "2.4.1"
    }
  }

  required_version = ">= 1.5.7"
}

