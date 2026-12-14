terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0, < 7.0"
    }
  }
}

variable "queue_name" {
  type = string
}

variable "producer_role_arn" {
  type = string
  validation {
    condition     = can(regex("^arn:(aws|aws-us-gov|aws-cn):iam::[0-9]{12}:role/[A-Za-z0-9_+=,.@/-]+$", var.producer_role_arn))
    error_message = "Use the exclusive approved Lambda or ledger writer role ARN."
  }
}

variable "async_function_version_arn" {
  type    = string
  default = null
  validation {
    condition = var.async_function_version_arn == null || can(regex(
      "^arn:(aws|aws-us-gov|aws-cn):lambda:[a-z0-9-]+:[0-9]{12}:function:[A-Za-z0-9_-]+:[1-9][0-9]*$",
    var.async_function_version_arn))
    error_message = "Use an exact published Lambda version for native destinations."
  }
}

variable "maximum_retry_attempts" {
  type    = number
  default = 0
}

variable "maximum_event_age_seconds" {
  type    = number
  default = 300
}

resource "aws_sqs_queue" "evidence" {
  name                       = var.queue_name
  sqs_managed_sse_enabled    = true
  visibility_timeout_seconds = 45
  message_retention_seconds  = 345600
}

data "aws_iam_policy_document" "queue" {
  statement {
    sid       = "DenyOtherSenders"
    effect    = "Deny"
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.evidence.arn]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    condition {
      test     = "ArnNotEquals"
      variable = "aws:PrincipalArn"
      values   = [var.producer_role_arn]
    }
  }
  statement {
    sid       = "RequireSecureTransport"
    effect    = "Deny"
    actions   = ["sqs:*"]
    resources = [aws_sqs_queue.evidence.arn]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_sqs_queue_policy" "evidence" {
  queue_url = aws_sqs_queue.evidence.id
  policy    = data.aws_iam_policy_document.queue.json
}

resource "aws_iam_role_policy" "writer" {
  name = "${var.queue_name}-evidence-writer"
  role = element(reverse(split("/", var.producer_role_arn)), 0)
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["sqs:SendMessage"]
      Resource = aws_sqs_queue.evidence.arn
    }]
  })
}

resource "aws_lambda_function_event_invoke_config" "version" {
  count                        = var.async_function_version_arn == null ? 0 : 1
  function_name                = trimsuffix(var.async_function_version_arn, ":${element(reverse(split(":", var.async_function_version_arn)), 0)}")
  qualifier                    = element(reverse(split(":", var.async_function_version_arn)), 0)
  maximum_retry_attempts       = var.maximum_retry_attempts
  maximum_event_age_in_seconds = var.maximum_event_age_seconds
  destination_config {
    on_success {
      destination = aws_sqs_queue.evidence.arn
    }
    on_failure {
      destination = aws_sqs_queue.evidence.arn
    }
  }
  depends_on = [aws_sqs_queue_policy.evidence, aws_iam_role_policy.writer]
}

output "event_queue_arn" {
  value = aws_sqs_queue.evidence.arn
}
