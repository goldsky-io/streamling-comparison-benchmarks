resource "aws_kms_key" "msk_sasl" {
  description = "KMS key for MSK SCRAM secret"

  tags = {
    Name = "${var.project_name}-msk-sasl"
  }
}

resource "aws_secretsmanager_secret" "msk_sasl" {
  name       = "AmazonMSK_${var.project_name}_sasl"
  kms_key_id = aws_kms_key.msk_sasl.key_id
  # Benchmark stack gets destroyed and re-created; skip the deletion
  # recovery window so the name is immediately reusable.
  recovery_window_in_days = 0

  tags = {
    Name = "${var.project_name}-msk-sasl"
  }
}

resource "aws_secretsmanager_secret_version" "msk_sasl" {
  secret_id = aws_secretsmanager_secret.msk_sasl.id

  secret_string = jsonencode({
    username = var.msk_sasl_username
    password = var.msk_sasl_password
  })
}

resource "aws_msk_configuration" "main" {
  name              = var.project_name
  kafka_versions    = ["3.9.x.kraft"]
  server_properties = "auto.create.topics.enable=true"
}

resource "aws_msk_cluster" "main" {
  cluster_name  = var.project_name
  kafka_version = "3.9.x.kraft"

  configuration_info {
    arn      = aws_msk_configuration.main.arn
    revision = aws_msk_configuration.main.latest_revision
  }

  number_of_broker_nodes = 3

  broker_node_group_info {
    instance_type = "express.m7g.xlarge"
    # The AZ-filtered subnet list: the unfiltered default set can include
    # us-east-1e, which MSK does not support.
    client_subnets  = slice(sort(data.aws_subnets.eks.ids), 0, 3)
    security_groups = [aws_security_group.msk.id]
  }

  client_authentication {
    sasl {
      scram = true
    }
  }

  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
    }
  }

  tags = {
    Name = var.project_name
  }
}

resource "aws_msk_scram_secret_association" "main" {
  cluster_arn     = aws_msk_cluster.main.arn
  secret_arn_list = [aws_secretsmanager_secret.msk_sasl.arn]
}
