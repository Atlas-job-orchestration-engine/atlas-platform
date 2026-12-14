terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0, < 7.0"
    }
  }
}

variable "role_name" {
  type = string
}

variable "source_worker_role_arn" {
  type = string
  validation {
    condition     = can(regex("^arn:(aws|aws-cn|aws-us-gov):iam::[0-9]{12}:role/[a-zA-Z0-9_+=,.@/-]+$", var.source_worker_role_arn))
    error_message = "Supply a specific IAM role ARN for the host worker."
  }
}

variable "external_id" {
  type      = string
  default   = null
  sensitive = true
}

variable "target_policy_json" {
  type = string
  validation {
    condition     = can(jsondecode(var.target_policy_json).Statement)
    error_message = "Supply a reviewed IAM permissions policy JSON document."
  }
}

data "aws_iam_policy_document" "trust" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "AWS"
      identifiers = [var.source_worker_role_arn]
    }
    dynamic "condition" {
      for_each = var.external_id == null ? [] : [var.external_id]
      content {
        test     = "StringEquals"
        variable = "sts:ExternalId"
        values   = [condition.value]
      }
    }
  }
}

resource "aws_iam_role" "target" {
  name               = var.role_name
  assume_role_policy = data.aws_iam_policy_document.trust.json
}

resource "aws_iam_role_policy" "target" {
  name   = "workload-access"
  role   = aws_iam_role.target.name
  policy = var.target_policy_json
}

output "target_role_arn" {
  value = aws_iam_role.target.arn
}
