data "aws_caller_identity" "current" {}

data "aws_vpc" "main" {
  id = var.vpc_id
}

locals {
  # EKS does not support us-east-1e
  eks_supported_azs = ["us-east-1a", "us-east-1b", "us-east-1c", "us-east-1d", "us-east-1f"]
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [var.vpc_id]
  }
}

data "aws_subnets" "eks" {
  filter {
    name   = "vpc-id"
    values = [var.vpc_id]
  }

  filter {
    name   = "availability-zone"
    values = local.eks_supported_azs
  }
}
