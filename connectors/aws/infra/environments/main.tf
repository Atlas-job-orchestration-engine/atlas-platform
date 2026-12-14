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

variable "approved_native_workers" {
  type    = set(string)
  default = []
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
    cpu                = optional(number, 512)
    memory             = optional(number, 1024)
    native_enabled     = optional(bool, false)
  }))
  default = {}
  validation {
    condition     = alltrue([for worker in keys(var.workers) : contains(["batch", "ec2-ssm", "lambda-sync", "lambda-async", "glue", "ecs"], worker)])
    error_message = "Use a registered AWS worker mode as each key."
  }
  validation {
    condition     = length(distinct([for worker in values(var.workers) : worker.task_role_arn])) == length(var.workers)
    error_message = "Assign a separate IAM task role to every worker."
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
  environment = merge(each.value.environment, each.value.native_enabled ? {
    SPRING_PROFILES_ACTIVE  = "native"
    ATLAS_SIMULATOR_ENABLED = "false"
    ATLAS_KAFKA_GROUP_ID    = "${var.environment_name}-atlas-worker-aws-${each.key}-v1"
    ATLAS_COMMAND_TOPIC     = "atlas.execution.command.aws.${each.key}.v1"
    ATLAS_OBSERVATION_TOPIC = "atlas.execution.observed.aws.${each.key}.v1"
  } : {})
  native_enabled  = each.value.native_enabled
  native_approved = contains(var.approved_native_workers, each.key)
  cpu             = each.value.cpu
  memory          = each.value.memory
  secrets         = each.value.secrets
  desired_count   = each.value.desired_count
}
