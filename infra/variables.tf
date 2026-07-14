variable "project_name" {
  type        = string
  description = "Name prefix for all resources (EKS cluster, MSK cluster, ECR repos, security groups)."
  default     = "streamling-comparison-benchmarks"
}

variable "vpc_id" {
  type        = string
  description = "VPC to deploy EKS and MSK into."
}

variable "msk_sasl_username" {
  type        = string
  description = "MSK SASL/SCRAM username stored in the cluster's Secrets Manager secret."
  default     = "bench"
}

variable "msk_sasl_password" {
  type        = string
  description = "MSK SASL/SCRAM password. Must match KAFKA_SASL_PASSWORD in streamling-msk-secret.yaml."
  sensitive   = true
}

variable "eks_k8s_version" {
  type        = string
  description = "Kubernetes version for the EKS cluster."
  default     = "1.34"
}

variable "admin_cidr" {
  type        = string
  description = "CIDR allowed to reach the EKS public API endpoint and admin security-group rules (typically your IP/32)."
}
