resource "aws_db_subnet_group" "postgres" {
  name       = var.project_name
  subnet_ids = data.aws_subnets.eks.ids

  tags = {
    Name = var.project_name
  }
}

resource "aws_db_parameter_group" "postgres" {
  name   = var.project_name
  family = "postgres17"

  parameter {
    name         = "shared_preload_libraries"
    value        = "pg_stat_statements"
    apply_method = "pending-reboot"
  }

  parameter {
    name         = "rds.force_ssl"
    value        = "1"
    apply_method = "pending-reboot"
  }

  tags = {
    Name = var.project_name
  }
}

resource "aws_db_instance" "postgres" {
  identifier     = var.project_name
  engine         = "postgres"
  engine_version = "17"
  instance_class = var.rds_instance_class

  allocated_storage = 100
  storage_type      = "gp3"

  db_name  = var.rds_database
  username = var.rds_username
  password = var.rds_password

  db_subnet_group_name   = aws_db_subnet_group.postgres.name
  parameter_group_name   = aws_db_parameter_group.postgres.name
  vpc_security_group_ids = [aws_security_group.rds.id]

  publicly_accessible     = false
  multi_az                = false
  backup_retention_period = 0
  skip_final_snapshot     = true
  deletion_protection     = false

  tags = {
    Name = var.project_name
  }
}
