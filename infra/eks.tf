resource "aws_iam_role" "eks_cluster" {
  name = "${var.project_name}-eks-cluster"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action = "sts:AssumeRole"
      Effect = "Allow"
      Principal = {
        Service = "eks.amazonaws.com"
      }
    }]
  })

  tags = {
    Name = "${var.project_name}-eks-cluster"
  }
}

resource "aws_iam_role_policy_attachment" "eks_cluster_policy" {
  role       = aws_iam_role.eks_cluster.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKSClusterPolicy"
}

resource "aws_iam_role" "eks_nodes" {
  name = "${var.project_name}-eks-nodes"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action = "sts:AssumeRole"
      Effect = "Allow"
      Principal = {
        Service = "ec2.amazonaws.com"
      }
    }]
  })

  tags = {
    Name = "${var.project_name}-eks-nodes"
  }
}

resource "aws_iam_role_policy_attachment" "eks_worker_node_policy" {
  role       = aws_iam_role.eks_nodes.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKSWorkerNodePolicy"
}

resource "aws_iam_role_policy_attachment" "eks_cni_policy" {
  role       = aws_iam_role.eks_nodes.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKS_CNI_Policy"
}

resource "aws_iam_role_policy_attachment" "eks_ecr_policy" {
  role       = aws_iam_role.eks_nodes.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly"
}

resource "aws_iam_role_policy_attachment" "eks_cloudwatch_agent_policy" {
  role       = aws_iam_role.eks_nodes.name
  policy_arn = "arn:aws:iam::aws:policy/CloudWatchAgentServerPolicy"
}

resource "aws_eks_cluster" "main" {
  name     = var.project_name
  version  = var.eks_k8s_version
  role_arn = aws_iam_role.eks_cluster.arn

  vpc_config {
    subnet_ids              = data.aws_subnets.eks.ids
    security_group_ids      = [aws_security_group.eks_cluster.id]
    endpoint_private_access = true
    endpoint_public_access  = true
    # The admin_cidr SG rule only gates the private endpoint ENIs; the managed
    # public endpoint needs its own allowlist.
    public_access_cidrs = [var.admin_cidr]
  }

  access_config {
    authentication_mode                         = "API_AND_CONFIG_MAP"
    bootstrap_cluster_creator_admin_permissions = true
  }

  depends_on = [
    aws_iam_role_policy_attachment.eks_cluster_policy,
  ]

  tags = {
    Name = var.project_name
  }
}

resource "aws_eks_access_entry" "root" {
  cluster_name  = aws_eks_cluster.main.name
  principal_arn = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"
  type          = "STANDARD"
}

resource "aws_eks_access_policy_association" "root" {
  cluster_name  = aws_eks_cluster.main.name
  principal_arn = aws_eks_access_entry.root.principal_arn
  policy_arn    = "arn:aws:eks::aws:cluster-access-policy/AmazonEKSClusterAdminPolicy"

  access_scope {
    type = "cluster"
  }
}

resource "aws_eks_node_group" "common" {
  cluster_name    = aws_eks_cluster.main.name
  node_group_name = "common"
  node_role_arn   = aws_iam_role.eks_nodes.arn
  subnet_ids      = data.aws_subnets.eks.ids
  instance_types  = ["m8i.xlarge"]
  ami_type        = "AL2023_x86_64_STANDARD"

  scaling_config {
    desired_size = 2
    min_size     = 1
    max_size     = 2
  }

  labels = {
    "node-type" = "common"
  }

  depends_on = [
    aws_iam_role_policy_attachment.eks_worker_node_policy,
    aws_iam_role_policy_attachment.eks_cni_policy,
    aws_iam_role_policy_attachment.eks_ecr_policy,
  ]

  tags = {
    Name = "${var.project_name}-common"
  }
}

resource "aws_eks_node_group" "bench" {
  cluster_name    = aws_eks_cluster.main.name
  node_group_name = "bench"
  node_role_arn   = aws_iam_role.eks_nodes.arn
  subnet_ids      = data.aws_subnets.eks.ids
  instance_types  = ["m8i.xlarge"]
  ami_type        = "AL2023_x86_64_STANDARD"
  disk_size       = 200

  scaling_config {
    desired_size = 1
    min_size     = 1
    max_size     = 1
  }

  labels = {
    "node-type" = "bench"
  }

  depends_on = [
    aws_iam_role_policy_attachment.eks_worker_node_policy,
    aws_iam_role_policy_attachment.eks_cni_policy,
    aws_iam_role_policy_attachment.eks_ecr_policy,
  ]

  tags = {
    Name = "${var.project_name}-bench"
  }
}

# resource "aws_eks_node_group" "bench_large" {
#   cluster_name    = aws_eks_cluster.main.name
#   node_group_name = "bench-large"
#   node_role_arn   = aws_iam_role.eks_nodes.arn
#   subnet_ids      = data.aws_subnets.eks.ids
#   instance_types  = ["m8i.8xlarge"]
#   ami_type        = "AL2023_x86_64_STANDARD"
#   disk_size       = 200
#
#   scaling_config {
#     desired_size = 1
#     min_size     = 1
#     max_size     = 1
#   }
#
#   labels = {
#     "node-type" = "bench-large"
#   }
#
#   depends_on = [
#     aws_iam_role_policy_attachment.eks_worker_node_policy,
#     aws_iam_role_policy_attachment.eks_cni_policy,
#     aws_iam_role_policy_attachment.eks_ecr_policy,
#   ]
#
#   tags = {
#     Name = "${var.project_name}-bench-large"
#   }
# }

resource "aws_eks_addon" "vpc_cni" {
  cluster_name = aws_eks_cluster.main.name
  addon_name   = "vpc-cni"
}

resource "aws_eks_addon" "coredns" {
  cluster_name = aws_eks_cluster.main.name
  addon_name   = "coredns"

  depends_on = [
    aws_eks_node_group.bench,
    # aws_eks_node_group.bench_large,
    aws_eks_node_group.common
  ]
}

resource "aws_eks_addon" "kube_proxy" {
  cluster_name = aws_eks_cluster.main.name
  addon_name   = "kube-proxy"
}

resource "aws_eks_addon" "pod_identity_agent" {
  cluster_name = aws_eks_cluster.main.name
  addon_name   = "eks-pod-identity-agent"
}

# CloudWatch Container Insights with enhanced observability

resource "aws_iam_role" "cloudwatch_observability" {
  name = "${var.project_name}-cloudwatch-observability"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action = ["sts:AssumeRole", "sts:TagSession"]
      Effect = "Allow"
      Principal = {
        Service = "pods.eks.amazonaws.com"
      }
    }]
  })

  tags = {
    Name = "${var.project_name}-cloudwatch-observability"
  }
}

resource "aws_iam_role_policy_attachment" "cloudwatch_observability" {
  role       = aws_iam_role.cloudwatch_observability.name
  policy_arn = "arn:aws:iam::aws:policy/CloudWatchAgentServerPolicy"
}

resource "aws_iam_role_policy_attachment" "cloudwatch_observability_xray" {
  role       = aws_iam_role.cloudwatch_observability.name
  policy_arn = "arn:aws:iam::aws:policy/AWSXrayWriteOnlyAccess"
}

resource "aws_eks_addon" "cloudwatch_observability" {
  cluster_name = aws_eks_cluster.main.name
  addon_name   = "amazon-cloudwatch-observability"
  # The appended otelConfig below depends on the agent's built-in pipelines,
  # which change between major versions (v8 added its own OTLP receiver).
  addon_version = "v8.0.1-eksbuild.1"

  pod_identity_association {
    role_arn        = aws_iam_role.cloudwatch_observability.arn
    service_account = "cloudwatch-agent"
  }

  # Since v8 the agent's built-in `otlp/cw_k8s_otlp` receiver already binds
  # :4317/:4318 and forwards OTLP metrics to CloudWatch's OTLP endpoint, so
  # streamling (http :4318) and flink (grpc :4317) push to it directly; a second
  # OTLP receiver on those ports crash-loops the agent ("address already in use").
  # Append an OpenTelemetry pipeline to the managed CloudWatch agent: scrape the
  # bento Prometheus pods, and forward it to CloudWatch's OTLP metrics
  # endpoint, which is queryable with PromQL in Query Studio. The `/cwagent`
  # suffixes keep these components from clashing with the pipelines the agent
  # creates for Container Insights. Uses the cloudwatch-agent service account's
  # existing CloudWatchAgentServerPolicy (SigV4, service "monitoring") — no extra IAM.
  #
  # Caveats to verify against a live cluster (inherent to reusing the managed agent):
  #  - The operator must expose the otlp receiver ports (:4317, :4318) on the
  #    cloudwatch-agent Service so the engines can reach it at
  #    cloudwatch-agent.amazon-cloudwatch.
  #  - Confirm the appended service.extensions (sigv4auth) merges with, rather than
  #    replaces, the agent's own extensions (check the resolved config in agent logs).
  configuration_values = jsonencode({
    agent = {
      otelConfig = {
        receivers = {
          "prometheus/cwagent" = {
            config = {
              scrape_configs = [{
                # Only bento is scraped (streamling and flink push OTLP). It serves
                # /metrics on a fixed port, so role:pod's default target address
                # (podIP:containerPort) and default /metrics path already point at
                # it — no relabel needs to build the address. That deliberately
                # avoids any `$` capture-group reference, which the OTel Collector's
                # config resolver would misread as an environment variable.
                job_name              = "bento"
                kubernetes_sd_configs = [{ role = "pod" }]
                relabel_configs = [
                  {
                    source_labels = ["__meta_kubernetes_pod_annotation_prometheus_io_scrape"]
                    action        = "keep"
                    regex         = "true"
                  },
                  {
                    source_labels = ["__meta_kubernetes_pod_container_port_number"]
                    action        = "keep"
                    regex         = "4195"
                  },
                  { source_labels = ["__meta_kubernetes_pod_label_engine"], target_label = "engine" },
                  { source_labels = ["__meta_kubernetes_pod_label_scenario"], target_label = "scenario" },
                ]
              }]
            }
          }
        }
        processors = {
          "batch/cwagent" = { send_batch_size = 200, timeout = "10s" }
        }
        exporters = {
          "otlphttp/cwagent" = {
            metrics_endpoint = "https://monitoring.us-east-1.amazonaws.com/v1/metrics"
            auth             = { authenticator = "sigv4auth/cwagent" }
          }
        }
        extensions = {
          "sigv4auth/cwagent" = { region = "us-east-1", service = "monitoring" }
        }
        service = {
          extensions = ["sigv4auth/cwagent"]
          pipelines = {
            "metrics/cwagent" = {
              receivers  = ["prometheus/cwagent"]
              processors = ["batch/cwagent"]
              exporters  = ["otlphttp/cwagent"]
            }
          }
        }
      }
    }
  })

  depends_on = [
    aws_eks_node_group.common,
    aws_eks_node_group.bench,
    # aws_eks_node_group.bench_large,
    aws_eks_addon.pod_identity_agent,
  ]
}
