terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0, < 7.0"
    }
  }
}

variable "environment_name" {
  type = string
}

variable "region" {
  type = string
}

variable "cluster_arn" {
  type = string
}

variable "private_subnet_ids" {
  type = list(string)
}

variable "workers" {
  type = map(object({
    image              = string
    task_role_arn      = string
    execution_role_arn = string
    security_group_ids = list(string)
    environment        = optional(map(string), {})
    secrets            = optional(map(string), {})
    desired_count      = optional(number, 0)
  }))
  default = {}
  validation {
    condition     = alltrue([for worker in keys(var.workers) : contains(["batch", "ec2-ssm", "lambda-sync", "lambda-async", "glue", "ecs"], worker)])
    error_message = "Use a registered AWS worker mode as each key."
  }
}

provider "aws" {
  region = var.region
}

module "worker" {
  for_each           = var.workers
  source             = "../modules/worker-service"
  name               = "atlas-${var.environment_name}-aws-${each.key}"
  region             = var.region
  cluster_arn        = var.cluster_arn
  private_subnet_ids = var.private_subnet_ids
  image              = each.value.image
  task_role_arn      = each.value.task_role_arn
  execution_role_arn = each.value.execution_role_arn
  security_group_ids = each.value.security_group_ids
  environment        = each.value.environment
  secrets            = each.value.secrets
  desired_count      = each.value.desired_count
}
